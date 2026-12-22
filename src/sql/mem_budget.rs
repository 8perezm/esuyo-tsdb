//! Bounded memory for materialising queries.
//!
//! Several SQL shapes must build an in-memory relation before they can
//! answer: a whole-table `ORDER BY`, a `GROUP BY` with many keys, a
//! window function, or a materialised join. Before this module existed
//! their allocations grew linearly with the input (measured: 30M-row
//! `ORDER BY` peaked at 3.4 GB RSS; 1M groups at 1.4 GB), so one query
//! could OOM the whole server.
//!
//! The budget is cooperative, like statement cancellation: executors
//! call [`charge`] when they are about to retain a batch of rows or
//! groups. A charge is recorded against the *current statement* and
//! against a process-wide total; exceeding either limit aborts that
//! statement with [`Error::ResultTooLarge`] (SQLSTATE `53200`) and
//! releases everything the statement reserved. Other connections —
//! including `INSERT`s — are unaffected because writes never charge.
//!
//! Fast paths (fast INSERT, streamed SELECT / COPY TO) do not call
//! [`charge`] at all, so they pay no per-row cost. The only overhead on
//! a materialising query is a handful of atomics at allocation points.

use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::error::{Error, Result};

/// Per-query budget when the machine's memory size cannot be read.
const FALLBACK_QUERY_MEMORY_LIMIT_BYTES: u64 = 1024 * 1024 * 1024;
/// Process-wide budget when the machine's memory size cannot be read.
const FALLBACK_TOTAL_MEMORY_LIMIT_BYTES: u64 = 4 * 1024 * 1024 * 1024;

/// Hard ceiling for either default budget (round 4, B2): the old
/// defaults (half / three quarters of RAM) let a handful of
/// concurrent materialising queries pin tens of GB before `53200`
/// fired - and the charges understated real RSS (the parser AST was
/// not charged at all). Both defaults are now capped at 4 GiB.
const MAX_DEFAULT_LIMIT_BYTES: u64 = 4 * 1024 * 1024 * 1024;

/// Default per-query budget: an eighth of the memory available to
/// this process, capped at 4 GiB.
pub fn default_query_limit() -> u64 {
    available_memory().map_or(FALLBACK_QUERY_MEMORY_LIMIT_BYTES, |m| {
        (m / 8).min(MAX_DEFAULT_LIMIT_BYTES)
    })
}

/// Default budget across all active queries: a quarter of the memory
/// available to this process, capped at 4 GiB (so on a large host
/// the process-wide budget, not a single query, is what stops two
/// concurrent ~4 GiB queries from coexisting).
pub fn default_total_limit() -> u64 {
    available_memory().map_or(FALLBACK_TOTAL_MEMORY_LIMIT_BYTES, |m| {
        (m / 4).min(MAX_DEFAULT_LIMIT_BYTES)
    })
}

/// Physical memory, or the container's cgroup v2 limit when that is lower.
fn available_memory() -> Option<u64> {
    static BYTES: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    *BYTES.get_or_init(|| {
        let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
        let physical = parse_mem_total(&meminfo)?;
        let cgroup = std::fs::read_to_string("/sys/fs/cgroup/memory.max")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok());
        Some(cgroup.map_or(physical, |c| c.min(physical)))
    })
}

fn parse_mem_total(meminfo: &str) -> Option<u64> {
    let line = meminfo.lines().find(|l| l.starts_with("MemTotal:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    kib.checked_mul(1024)
}

/// Environment overrides for the two defaults (also exposed as server
/// flags). A bare integer is bytes; `kb`/`mb`/`gb` suffixes are accepted.
pub const QUERY_LIMIT_ENV: &str = "ESUYO_QUERY_MEMORY_LIMIT_BYTES";
pub const TOTAL_LIMIT_ENV: &str = "ESUYO_TOTAL_MEMORY_LIMIT_BYTES";

/// Process-wide reservations. `limit == 0` disables the total guard.
struct GlobalMemory {
    used: AtomicU64,
    limit: AtomicU64,
}

impl GlobalMemory {
    const fn new() -> Self {
        GlobalMemory {
            used: AtomicU64::new(0),
            limit: AtomicU64::new(0),
        }
    }

    /// Reserve `bytes` against the process-wide limit, returning the same
    /// error a statement reports over the wire when the limit is exceeded.
    fn reserve(&self, bytes: u64) -> Result<()> {
        let limit = self.limit.load(Ordering::Relaxed);
        let mut total = self.used.load(Ordering::Relaxed);
        loop {
            let candidate = total.saturating_add(bytes);
            if limit > 0 && candidate > limit {
                return Err(Error::ResultTooLarge(format!(
                    "query needs at least {bytes} more bytes, exceeding the server total memory limit of {limit} bytes"
                )));
            }
            match self.used.compare_exchange_weak(
                total,
                candidate,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => total = actual,
            }
        }
    }

    fn release(&self, bytes: u64) {
        self.used.fetch_sub(bytes, Ordering::Relaxed);
    }

    #[cfg(test)]
    fn used(&self) -> u64 {
        self.used.load(Ordering::Relaxed)
    }
}

static GLOBAL: GlobalMemory = GlobalMemory::new();

thread_local! {
    /// Statement currently executing on this thread. A `spawn_blocking`
    /// engine call runs entirely on one thread, so a thread-local is
    /// safe; rayon workers get the budget through an explicit Arc.
    static CURRENT: RefCell<Option<Arc<QueryMemory>>> = const { RefCell::new(None) };
    /// Per-session override set by the wire layer around an engine call.
    /// `None` = unset (use the engine default); `Some(0)` = explicitly
    /// disabled (MED-1: must not fall back to the default).
    static LIMIT_OVERRIDE: Cell<Option<u64>> = const { Cell::new(None) };
}

/// Set the process-wide total budget. Called when an engine is built;
/// as with the decoded-column cache, the last engine opened wins.
pub(crate) fn set_total_limit(bytes: u64) {
    GLOBAL.limit.store(bytes, Ordering::Relaxed);
}

/// A reservation of `bytes` against the process-wide total alone,
/// released on drop. Used by the pre-parse VALUES/AST cost check
/// (`Engine::parse_one`): the estimate is reserved for the duration
/// of the parse itself, so a second concurrent oversized parse is
/// refused (53200, total limit) *before* it builds its AST - while
/// the first query's real charges take over against the total in
/// planning/execution. `bytes == 0` and a disabled total limit
/// (`0`) make this a no-op reservation.
pub(crate) struct GlobalReservation {
    bytes: u64,
}

impl GlobalReservation {
    pub(crate) fn try_reserve(bytes: u64) -> Result<Self> {
        GLOBAL.reserve(bytes)?;
        Ok(GlobalReservation { bytes })
    }
}

impl Drop for GlobalReservation {
    fn drop(&mut self) {
        if self.bytes > 0 {
            GLOBAL.release(self.bytes);
            self.bytes = 0;
        }
    }
}

/// Parse a byte limit: a bare integer is bytes; suffixes `kb`/`mb`/`gb`
/// (case-insensitive, optional `b`, optional spaces) scale by 1000.
/// `None` means unparseable (callers fall back to their default); `0`
/// disables the guard.
pub(crate) fn parse_limit(raw: &str) -> Option<u64> {
    let v = raw.trim().trim_matches('\'').trim().to_ascii_lowercase();
    if v.is_empty() || v.starts_with('-') {
        return None;
    }
    const SUFFIXES: &[(&str, u64)] = &[
        ("kilobytes", 1_000),
        ("kilobyte", 1_000),
        ("kb", 1_000),
        ("k", 1_000),
        ("megabytes", 1_000_000),
        ("megabyte", 1_000_000),
        ("mb", 1_000_000),
        ("m", 1_000_000),
        ("gigabytes", 1_000_000_000),
        ("gigabyte", 1_000_000_000),
        ("gb", 1_000_000_000),
        ("g", 1_000_000_000),
        ("bytes", 1),
        ("byte", 1),
        ("b", 1),
    ];
    let (num, mult) = SUFFIXES
        .iter()
        .find(|(suf, _)| v.ends_with(suf))
        .map_or((v.as_str(), 1u64), |(suf, m)| {
            (v[..v.len() - suf.len()].trim(), *m)
        });
    let n: f64 = num.trim().parse().ok()?;
    if !n.is_finite() || n < 0.0 {
        return None;
    }
    Some((n * mult as f64).round().min(u64::MAX as f64) as u64)
}

/// Read an environment override with `parse_limit`.
pub(crate) fn env_limit(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| parse_limit(&v))
}

/// A statement's memory budget. Reservations are cumulative within a
/// statement and released together when it finishes (RAII), which is
/// conservative: a query that frees and reuses a buffer is charged for
/// both, but never under-counted. The big materialising paths retain
/// their buffers until the final result is built, so cumulative charge
/// closely tracks their real peak.
pub(crate) struct QueryMemory {
    used: AtomicU64,
    limit: u64,
    /// The process-wide counter this statement reserves against. Tests
    /// inject an isolated instance so they cannot disturb other tests.
    global: &'static GlobalMemory,
}

impl QueryMemory {
    fn new(limit: u64) -> Self {
        Self::with_global(limit, &GLOBAL)
    }

    fn with_global(limit: u64, global: &'static GlobalMemory) -> Self {
        QueryMemory {
            used: AtomicU64::new(0),
            limit,
            global,
        }
    }

    /// Reserve `bytes`. Returns the same error the statement reports
    /// over the wire when either the per-query or the total limit is
    /// exceeded.
    pub(crate) fn charge(&self, bytes: u64) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        // Global first: it is the shared scarce resource. CAS keeps the
        // check and the increment atomic even with concurrent queries.
        self.global.reserve(bytes)?;
        let mut used = self.used.load(Ordering::Relaxed);
        loop {
            let candidate = used.saturating_add(bytes);
            if self.limit > 0 && candidate > self.limit {
                // Per-query limit wins: release the global reservation.
                self.global.release(bytes);
                return Err(Error::ResultTooLarge(format!(
                    "query requires at least {candidate} bytes of memory, exceeding the per-query limit of {} bytes",
                    self.limit
                )));
            }
            match self.used.compare_exchange_weak(
                used,
                candidate,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => used = actual,
            }
        }
    }
}

impl Drop for QueryMemory {
    fn drop(&mut self) {
        let used = self.used.swap(0, Ordering::Relaxed);
        if used > 0 {
            self.global.release(used);
        }
    }
}

/// Installs a statement budget for the current thread and restores the
/// previous one on drop (so nested engine calls cannot clobber it).
pub(crate) struct QueryGuard {
    prev: Option<Arc<QueryMemory>>,
}

impl QueryGuard {
    pub(crate) fn enter(default_limit: u64) -> Self {
        let limit = LIMIT_OVERRIDE.with(|c| c.get()).unwrap_or(default_limit);
        let memory = Arc::new(QueryMemory::new(limit));
        let prev = CURRENT.with(|c| c.replace(Some(memory)));
        QueryGuard { prev }
    }

    /// Install an existing budget handle (parallel chunk workers
    /// re-entering the calling statement's budget, #45).
    pub(crate) fn enter_existing(memory: Arc<QueryMemory>) -> Self {
        let prev = CURRENT.with(|c| c.replace(Some(memory)));
        QueryGuard { prev }
    }
}

impl Drop for QueryGuard {
    fn drop(&mut self) {
        CURRENT.with(|c| {
            c.replace(self.prev.take());
        });
    }
}

/// Overrides the per-query limit for statements executed on this
/// thread until the guard drops (wire sessions use it for
/// `SET esuyo_query_memory_limit`).
pub(crate) struct LimitOverride {
    prev: Option<u64>,
}

impl LimitOverride {
    pub(crate) fn new(limit: u64) -> Self {
        let prev = LIMIT_OVERRIDE.with(|c| c.replace(Some(limit)));
        LimitOverride { prev }
    }
}

impl Drop for LimitOverride {
    fn drop(&mut self) {
        LIMIT_OVERRIDE.with(|c| c.set(self.prev));
    }
}

/// The per-statement limit currently installed on this thread, if
/// any. Explicit-transaction staging (design the transactions design notes) reads
/// this to bound its retained buffer by the same budget a single
/// statement would get; `None` outside a guarded statement.
pub(crate) fn current_limit() -> Option<u64> {
    CURRENT.with(|c| c.borrow().as_ref().map(|q| q.limit))
}

/// Effective limit for a caller-supplied default: the wire session's
/// `LIMIT_OVERRIDE` wins when set, mirroring [`QueryGuard::enter`].
pub(crate) fn effective_limit(default_limit: u64) -> u64 {
    LIMIT_OVERRIDE.with(|c| c.get()).unwrap_or(default_limit)
}

/// Charge retained bytes to the current statement. A no-op when no
/// statement guard is installed (fast paths that never call this).
pub(crate) fn charge(bytes: u64) -> Result<()> {
    CURRENT.with(|c| match c.borrow().as_ref() {
        Some(q) => q.charge(bytes),
        None => Ok(()),
    })
}

/// The current statement's budget handle, if any, for parallel charge.
pub(crate) fn current() -> Option<Arc<QueryMemory>> {
    CURRENT.with(|c| c.borrow().clone())
}

/// The session limit override installed on this thread, if any
/// (for re-entry on parallel chunk workers, #45).
pub(crate) fn limit_override() -> Option<u64> {
    LIMIT_OVERRIDE.with(|c| c.get())
}

#[cfg(test)]
mod tests {
    use super::*;

    // An isolated global for unit tests. Production code never sees it, so
    // changing its limit cannot interfere with other lib tests that run in
    // parallel on the production GLOBAL.
    static TEST_GLOBAL: GlobalMemory = GlobalMemory::new();

    // Serialise (and reset) the tests that touch TEST_GLOBAL.
    static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn setup() -> std::sync::MutexGuard<'static, ()> {
        let guard = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        TEST_GLOBAL.used.store(0, Ordering::Relaxed);
        TEST_GLOBAL.limit.store(0, Ordering::Relaxed);
        guard
    }

    #[test]
    fn default_limits_are_capped_at_4gib() {
        // (B2): defaults are min(RAM/8, 4 GiB) per query and
        // min(RAM/4, 4 GiB) in total - never the old RAM/2 / 3RAM/4.
        assert!(default_query_limit() <= 4 * 1024 * 1024 * 1024);
        assert!(default_total_limit() <= 4 * 1024 * 1024 * 1024);
        assert!(default_query_limit() > 0);
        assert!(default_total_limit() >= default_query_limit());
    }

    #[test]
    fn mem_total_is_read_from_meminfo() {
        let text = "MemTotal:       64000000 kB\nMemFree:        1 kB\n";
        assert_eq!(parse_mem_total(text), Some(64_000_000 * 1024));
        assert_eq!(parse_mem_total("MemFree: 1 kB\n"), None);
    }

    #[test]
    fn parse_limit_suffixes_and_invalid() {
        assert_eq!(parse_limit("1024"), Some(1024));
        assert_eq!(parse_limit(" 2 mb "), Some(2_000_000));
        assert_eq!(parse_limit("1gb"), Some(1_000_000_000));
        assert_eq!(parse_limit("'64MB'"), Some(64_000_000));
        assert_eq!(parse_limit("0"), Some(0));
        assert_eq!(parse_limit("-1"), None);
        assert_eq!(parse_limit("abc"), None);
        assert_eq!(parse_limit(""), None);
    }

    #[test]
    fn per_query_limit_rejects_and_releases() {
        let _g = setup();
        let q = QueryMemory::with_global(100, &TEST_GLOBAL);
        q.charge(60).expect("60 within 100");
        assert_eq!(TEST_GLOBAL.used(), 60);
        let err = q.charge(50).unwrap_err();
        assert!(matches!(err, Error::ResultTooLarge(_)), "{err:?}");
        assert!(err.to_string().contains("per-query limit"), "{err}");
        // The rejected charge was rolled back from the global counter.
        assert_eq!(TEST_GLOBAL.used(), 60);
        drop(q);
        assert_eq!(TEST_GLOBAL.used(), 0);
    }

    #[test]
    fn total_limit_rejects_across_queries() {
        let _g = setup();
        TEST_GLOBAL.limit.store(150, Ordering::Relaxed);
        let a = QueryMemory::with_global(0, &TEST_GLOBAL); // no per-query limit
        let b = QueryMemory::with_global(0, &TEST_GLOBAL);
        a.charge(100).expect("a fits");
        let err = b.charge(60).unwrap_err();
        assert!(matches!(err, Error::ResultTooLarge(_)), "{err:?}");
        assert!(err.to_string().contains("total memory limit"), "{err}");
        // a can still grow within the remaining budget.
        a.charge(50).expect("still fits exactly");
        let err = a.charge(1).unwrap_err();
        assert!(matches!(err, Error::ResultTooLarge(_)), "{err:?}");
        drop(a);
        drop(b);
        assert_eq!(TEST_GLOBAL.used(), 0);
    }

    #[test]
    fn thread_guard_and_override() {
        // Uses the thread-local guard on the production GLOBAL, but never
        // changes its limit, so it cannot disturb parallel lib tests.
        let _ov = LimitOverride::new(32);
        let guard = QueryGuard::enter(1024);
        // The override, not the engine default, is what counts.
        charge(16).expect("16 within override 32");
        assert!(charge(20).is_err());
        assert_eq!(current().expect("guard installed").limit, 32);
        drop(guard);
        // No statement installed: charge is a no-op.
        charge(1_000_000).expect("no guard -> no-op");
        drop(_ov);
        // MED-1: an explicit override of 0 disables the limit instead
        // of falling back to the default.
        let ov0 = LimitOverride::new(0);
        assert_eq!(effective_limit(1024), 0);
        let guard = QueryGuard::enter(1024);
        assert_eq!(current().expect("guard installed").limit, 0);
        charge(1_000_000).expect("explicit 0 disables per-query limit");
        drop(guard);
        drop(ov0);
        assert_eq!(effective_limit(1024), 1024);
        let guard = QueryGuard::enter(1024);
        assert_eq!(current().expect("guard installed").limit, 1024);
        drop(guard);
    }
}
