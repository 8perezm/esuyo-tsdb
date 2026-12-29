//! Bounded fan-out for independent durability work (#382).
//!
//! DELETE/UPDATE commit fsyncs every live column of every touched
//! partition, then writes and fsyncs each partition's sidecar, bitmap
//! or patch and pointer, all while the table delete guard (and at
//! apply, `repl_write_lock`) is held. Done one after another that is
//! about 13 journal-commit waits per partition, so on a saturated
//! disk the hold grows with the partition count. Concurrent fsyncs
//! share journal commits, and neither columns nor partitions depend
//! on each other, so they run side by side.

use std::time::{Duration, Instant};

use crate::error::Result;

/// Partitions worked on at once by one statement or apply.
pub(crate) const PARTITION_WIDTH: usize = 16;
/// Column files of one partition fsynced at once.
pub(super) const COLUMN_WIDTH: usize = 8;

/// Below this much elapsed time the device is not what the caller is
/// waiting on (page cache or RAM disk), and starting threads would
/// only add to the statement.
pub(crate) const FAN_OUT_AFTER: Duration = Duration::from_micros(300);

/// Run `f` over `items` and return the results in item order. Items run
/// inline until they have taken [`FAN_OUT_AFTER`]; the rest then run on
/// up to `width` threads (the caller is one of them). Every item is
/// attempted; the first error in item order is returned. A failed
/// thread spawn only narrows the fan-out. `f` must not take a lock the
/// calling thread holds.
pub(crate) fn fan_out<T: Send, R: Send>(
    width: usize,
    items: Vec<T>,
    f: impl Fn(T) -> Result<R> + Sync,
) -> Result<Vec<R>> {
    let started = Instant::now();
    let mut results = Vec::with_capacity(items.len());
    let mut items = items.into_iter();
    for item in items.by_ref() {
        results.push(f(item));
        if started.elapsed() >= FAN_OUT_AFTER {
            break;
        }
    }
    let rest: Vec<T> = items.collect();
    if !rest.is_empty() {
        results.extend(side_by_side(width, rest, &f));
    }
    results.into_iter().collect()
}

/// [`fan_out`] without its inline probe: every item goes straight to
/// the threaded drain. For callers that already probed inline
/// themselves (the #382 round-14 `Table::flush` fast path synced a
/// prefix in place and only cloned fds for the remainder once the
/// device proved slow) — re-probing would re-run the first remainder
/// item inline and double the slow-device prefix cost.
pub(crate) fn fan_out_now<T: Send, R: Send>(
    width: usize,
    items: Vec<T>,
    f: impl Fn(T) -> Result<R> + Sync,
) -> Result<Vec<R>> {
    if items.is_empty() {
        return Ok(Vec::new());
    }
    side_by_side(width, items, &f).into_iter().collect()
}

/// [`fan_out`]'s threaded part.
fn side_by_side<T: Send, R: Send>(
    width: usize,
    items: Vec<T>,
    f: &(impl Fn(T) -> Result<R> + Sync),
) -> Vec<Result<R>> {
    let extra = width.min(items.len()).saturating_sub(1);
    let mut slots: Vec<Option<Result<R>>> = items.iter().map(|_| None).collect();
    {
        let queue = parking_lot::Mutex::new(items.into_iter().zip(slots.iter_mut()));
        let drain = || loop {
            let next = queue.lock().next();
            let Some((item, slot)) = next else {
                break;
            };
            *slot = Some(f(item));
        };
        #[cfg(any(test, feature = "fault-inject"))]
        let faults = super::store::SyncFaults::capture();
        #[cfg(any(test, feature = "fault-inject"))]
        let synced = parking_lot::Mutex::new(Vec::new());
        #[cfg(any(test, feature = "fault-inject"))]
        let intervals = parking_lot::Mutex::new(Vec::new());
        std::thread::scope(|scope| {
            for _ in 0..extra {
                let worker = || {
                    #[cfg(any(test, feature = "fault-inject"))]
                    faults.install();
                    drain();
                    #[cfg(any(test, feature = "fault-inject"))]
                    synced.lock().extend(crate::table::take_synced_files());
                    #[cfg(any(test, feature = "fault-inject"))]
                    intervals.lock().extend(super::store::take_sync_intervals());
                };
                if std::thread::Builder::new()
                    .name("esuyo-sync".into())
                    .spawn_scoped(scope, worker)
                    .is_err()
                {
                    break;
                }
            }
            drain();
        });
        #[cfg(any(test, feature = "fault-inject"))]
        for path in synced.into_inner() {
            crate::table::record_synced_file(&path);
        }
        #[cfg(any(test, feature = "fault-inject"))]
        super::store::record_sync_intervals(intervals.into_inner());
    }
    slots
        .into_iter()
        .map(|slot| slot.expect("every queued item ran"))
        .collect()
}
