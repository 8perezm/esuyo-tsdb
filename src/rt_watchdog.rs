//! Runtime-stall watchdog + table-guard holder registry (wedge3).
//!
//! History: the Raft wedge (ROADMAP-V1 row H) presented as a live
//! process that accepted connections but never answered.  The first
//! fix attempt (`fix/raft-wedge`) and its review measured 212
//! "runtime stalled" events in 160 minutes, but the watchdog that
//! produced them lived only on that unmerged branch — current `main`
//! has no stall detector at all, so a wedged node is indistinguishable
//! from a slow one until clients time out.
//!
//! This module provides the two halves of the diagnosis:
//!
//! * A cheap progress counter (`note_progress`, bumped on every
//!   applied-seq advance in `ReplState`) and a watchdog
//!   thread (spawned only by the `esuyo-server` binary) that ticks
//!   once a second.  If apply progress stops for >= 30 s while table
//!   guards are being held, it logs `runtime stalled` with the stuck
//!   guard holders named below.  The tick is one atomic load plus,
//!   only on the stall path, a registry scan — no measurable cost on
//!   the statement hot path beyond one atomic increment per applied
//!   record.
//!
//! * A holder registry for the per-table commit/delete guards
//!   (`src/sql/catalog.rs`): acquiring either guard registers
//!   (kind, table, acquiring thread, acquisition site via
//!   `#[track_caller]`, instant); dropping the RAII wrapper
//!   unregisters.  `parking_lot` guards carry no owner/site
//!   information, so tracking has to live in the wrapper.  On a stall
//!   the watchdog dumps holders sorted by age, which names the exact
//!   guard (and statement site) in the lock cycle instead of forcing
//!   a post-mortem `/proc` excavation.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Apply-progress counter (applied-seq advances).
static PROGRESS: AtomicU64 = AtomicU64::new(0);
/// Monotonic registration ids.
static NEXT_ID: AtomicU64 = AtomicU64::new(1);
/// Watchdog spawned at most once per process.
static SPAWNED: AtomicBool = AtomicBool::new(false);
/// Registry master switch (round-2 perf fix): registration is a
/// single relaxed atomic load when disabled, so library/test use
/// (watchdog never spawned) pays ~nothing on the guard hot path.
/// `spawn_watchdog` enables it.  When enabled, registration stores
/// the `ThreadId` by value and the `#[track_caller]` location as
/// `&'static` file/line — no formatting and no per-acquire string
/// allocation beyond the table name.
static ENABLED: AtomicBool = AtomicBool::new(false);

/// Stall threshold: no apply progress for this long while guards are
/// held counts as a stall.  Normal guard holds are milliseconds;
/// DDL proposal waits under load are seconds at most.
const STALL_AFTER: Duration = Duration::from_secs(30);
/// Re-log interval while a stall persists.
const RELOG_EVERY: Duration = Duration::from_secs(60);

#[derive(Clone)]
struct GuardRecord {
    id: u64,
    kind: &'static str,
    table: String,
    thread: std::thread::ThreadId,
    site_file: &'static str,
    site_line: u32,
    since: Instant,
}

fn registry() -> &'static parking_lot::Mutex<Vec<GuardRecord>> {
    static REGISTRY: std::sync::OnceLock<parking_lot::Mutex<Vec<GuardRecord>>> =
        std::sync::OnceLock::new();
    REGISTRY.get_or_init(|| parking_lot::Mutex::new(Vec::new()))
}

/// Applied-seq advances recorded so far.
#[cfg(test)]
pub(crate) fn progress() -> u64 {
    PROGRESS.load(Ordering::Relaxed)
}

/// Record one applied-seq advance (called from `ReplState`).  One atomic increment; safe to call at
/// apply frequency.
pub(crate) fn note_progress() {
    PROGRESS.fetch_add(1, Ordering::Relaxed);
}

/// Register a guard acquisition; returns the id the matching
/// `unregister_guard` must be called with (from the wrapper's Drop).
/// `site` is a `#[track_caller]` location: file/line are `&'static`
/// data, so registration needs no formatting allocation for the site.
pub(crate) fn register_guard(
    kind: &'static str,
    table: &str,
    site: &'static std::panic::Location<'static>,
) -> u64 {
    if !ENABLED.load(Ordering::Relaxed) {
        return 0;
    }
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    registry().lock().push(GuardRecord {
        id,
        kind,
        table: table.to_string(),
        thread: std::thread::current().id(),
        site_file: site.file(),
        site_line: site.line(),
        since: Instant::now(),
    });
    id
}

/// Remove a registration (wrapper Drop).
pub(crate) fn unregister_guard(id: u64) {
    if id == 0 {
        return;
    }
    let mut reg = registry().lock();
    if let Some(pos) = reg.iter().position(|r| r.id == id) {
        reg.swap_remove(pos);
    }
}

/// Currently-held guards, oldest first, formatted for a stall log.
/// Holders younger than `min_age` are omitted (normal statements hold
/// guards for milliseconds; the wedge is a holder that never lets go).
pub(crate) fn dump_holders(min_age: Duration) -> String {
    let now = Instant::now();
    let mut held: Vec<GuardRecord> = {
        let reg = registry().lock();
        reg.iter()
            .filter(|r| now.duration_since(r.since) >= min_age)
            .cloned()
            .collect()
    };
    held.sort_by_key(|r| r.since);
    let rows: Vec<String> = held
        .iter()
        .map(|r| {
            format!(
                "guard#{} kind={} table={} thread={:?} site={}:{} held_ms={}",
                r.id,
                r.kind,
                r.table,
                r.thread,
                r.site_file,
                r.site_line,
                now.duration_since(r.since).as_millis()
            )
        })
        .collect();
    if rows.is_empty() {
        "guard holders: none older than threshold".to_string()
    } else {
        format!("guard holders (oldest first):\n{}", rows.join("\n"))
    }
}

fn any_guard_held_longer_than(dur: Duration) -> bool {
    let now = Instant::now();
    registry()
        .lock()
        .iter()
        .any(|r| now.duration_since(r.since) >= dur)
}

/// Spawn the watchdog thread (idempotent; call once from the server
/// binary's main).  Deliberately NOT spawned by library openers, so
/// embedded/test engines pay only the registry + counter costs.
pub fn spawn_watchdog() {
    if SPAWNED.swap(true, Ordering::SeqCst) {
        return;
    }
    ENABLED.store(true, Ordering::Relaxed);
    let _ = std::thread::Builder::new()
        .name("rt-watchdog".into())
        .spawn(|| {
            let mut last_progress = PROGRESS.load(Ordering::Relaxed);
            let mut last_change = Instant::now();
            let mut last_log: Option<Instant> = None;
            loop {
                std::thread::sleep(Duration::from_secs(1));
                let p = PROGRESS.load(Ordering::Relaxed);
                if p != last_progress {
                    last_progress = p;
                    last_change = Instant::now();
                    last_log = None;
                    continue;
                }
                let silent = last_change.elapsed();
                if silent >= STALL_AFTER && any_guard_held_longer_than(STALL_AFTER) {
                    let due = last_log.is_none_or(|t| t.elapsed() >= RELOG_EVERY);
                    if due {
                        last_log = Some(Instant::now());
                        crate::log_line!(
                            "esuyo-server: runtime stalled: no apply progress for {}s; {}",
                            silent.as_secs(),
                            dump_holders(STALL_AFTER)
                        );
                    }
                }
            }
        });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_tracks_and_dumps_holders() {
        // Registration is gated on ENABLED (off unless the watchdog
        // is spawned); enable it for this test's registry checks.
        ENABLED.store(true, Ordering::Relaxed);
        let id = register_guard("commit", "t_watch", std::panic::Location::caller());
        // Younger than any threshold: hidden by the age filter.
        assert!(dump_holders(Duration::from_secs(3600)).contains("none older"));
        // Zero threshold: visible, with kind/table/site named.
        let dump = dump_holders(Duration::ZERO);
        assert!(dump.contains("kind=commit"), "{dump}");
        assert!(dump.contains("table=t_watch"), "{dump}");
        assert!(dump.contains("site=src/rt_watchdog.rs:"), "{dump}");
        unregister_guard(id);
        assert!(!dump_holders(Duration::ZERO).contains("t_watch"));
        // Double-unregister is a no-op, not a panic.
        unregister_guard(id);
    }

    /// The server's manual-WAL path (standalone included) must count
    /// as progress, or every guard held 30 s is reported as "no apply
    /// progress" for the whole process uptime (#382).
    #[test]
    fn manual_wal_apply_counts_as_progress_382() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = crate::ReplConfig {
            node_id: "leader".to_string(),
            initial_role: Some(crate::repl::state::Role::Leader),
            ack_mode: crate::AckMode::Local,
            ..Default::default()
        };
        let state = crate::ReplState::new(dir.path().to_path_buf(), config).expect("state");
        let options = crate::EngineOptions {
            replication: Some(state),
            ..Default::default()
        };
        let engine = crate::Engine::open_with_options(dir.path(), options).expect("engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, v LONG)")
            .expect("create");
        let before = progress();
        engine
            .execute("INSERT INTO t VALUES ('2026-12-01 00:00:00', 1)")
            .expect("insert");
        assert!(progress() > before, "apply advanced without progress");
    }

    #[test]
    fn progress_counter_advances() {
        let before = PROGRESS.load(Ordering::Relaxed);
        note_progress();
        assert_eq!(PROGRESS.load(Ordering::Relaxed), before + 1);
    }
}
