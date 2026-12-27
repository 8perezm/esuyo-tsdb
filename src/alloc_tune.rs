//! glibc allocator tuning for the server/gateway binaries (#335).
//!
//! Long constant-volume soaks (jobs/cluster/soak-long-335.md) showed the
//! single server's anonymous RSS growing ~+9.7 MB/h at constant live data,
//! ~96% of it free chunks inside glibc arenas (mallinfo2 fordblks). The
//! shipped periodic `malloc_trim(0)` only releases the *main* arena's top,
//! so fragmented non-main arenas keep retaining memory.
//!
//! The tuning applied here (Linux/glibc only, at binary startup, before
//! the Tokio runtime and its worker threads exist) is:
//! - `M_ARENA_MAX`: cap the number of per-thread arenas (glibc default is
//!   8 per core; a server creates ~38 arenas on a 6-core host). Fewer
//!   arenas means fewer fragmented free pools that can never coalesce
//!   back to a heap top.
//! - `M_TRIM_THRESHOLD`: lower it so freeing back to an arena top returns
//!   pages to the OS sooner (this applies per arena, unlike malloc_trim).
//! - Keep the periodic `malloc_trim(0)` thread (main-arena top only).
//!
//! `M_MMAP_THRESHOLD` is deliberately NOT lowered: with an arena cap in
//! place, serving >=64 KiB allocations via mmap regressed the query
//! workload by +29%..+47% in ABBA tests (allocations serialise on the
//! capped arenas' mmap path), while on its own it lowered the retained
//! level without flattening the growth slope.
//!
//! Operator override: if the matching glibc environment variable
//! (`MALLOC_ARENA_MAX`, `MALLOC_TRIM_THRESHOLD_`) is set to a valid
//! positive integer, that knob is left at the environment value instead
//! of the built-in default.
//!
//! On non-Linux targets everything here is a no-op: the system allocator
//! is untouched and no thread is spawned.

/// Built-in arena cap (glibc default: 8 x cores). 16 keeps the query
/// workload within +2% in ABBA tests while cutting the number of
/// fragmented free pools roughly in half on typical hosts.
pub const ARENA_MAX: i64 = 16;
/// Built-in `M_TRIM_THRESHOLD` in bytes (glibc default: 128 KiB).
pub const TRIM_THRESHOLD: i64 = 64 * 1024;

/// Outcome of one [`tune_glibc_allocator`] call: the return value of each
/// `mallopt` (1 = applied), or 0 for knobs skipped (environment override)
/// / unavailable on this platform.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TuneReport {
    pub arena_max_rc: i32,
    pub trim_threshold_rc: i32,
}

/// Parse an operator override for `name`: `Some(value)` only for a valid
/// positive integer already present in the environment.
fn env_override(name: &str) -> Option<i64> {
    match std::env::var(name) {
        Ok(v) => v.trim().parse::<i64>().ok().filter(|&n| n > 0),
        Err(_) => None,
    }
}

/// Apply the built-in mallopt tuning on Linux/glibc; a no-op elsewhere.
/// Knobs with a valid environment override keep the environment value.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub fn tune_glibc_allocator() -> TuneReport {
    // SAFETY: mallopt is glibc's documented tuning entry point; it takes
    // the allocator's own locks. Called once at process startup, before
    // the async runtime spawns worker threads.
    unsafe {
        let arena_max_rc = if env_override("MALLOC_ARENA_MAX").is_some() {
            0
        } else {
            libc::mallopt(libc::M_ARENA_MAX, ARENA_MAX as libc::c_int)
        };
        let trim_threshold_rc = if env_override("MALLOC_TRIM_THRESHOLD_").is_some() {
            0
        } else {
            libc::mallopt(libc::M_TRIM_THRESHOLD, TRIM_THRESHOLD as libc::c_int)
        };
        TuneReport {
            arena_max_rc,
            trim_threshold_rc,
        }
    }
}

/// Non-Linux/glibc-mallopt build: tuning is a no-op (system allocator).
#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub fn tune_glibc_allocator() -> TuneReport {
    TuneReport::default()
}

static TRIM_STARTED: std::sync::Once = std::sync::Once::new();

/// Startup hook for the binaries: apply allocator tuning, then spawn the
/// periodic main-arena `malloc_trim(0)` housekeeping thread (Linux only).
/// Idempotent: later calls do nothing.
pub fn init_allocator_tuning() {
    TRIM_STARTED.call_once(|| {
        let _ = tune_glibc_allocator();
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        std::thread::spawn(|| loop {
            std::thread::sleep(std::time::Duration::from_secs(10));
            // SAFETY: glibc `malloc_trim(0)` on Linux; takes the
            // allocator's own locks and frees only unused heap top.
            unsafe {
                libc::malloc_trim(0);
            }
        });
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn built_in_constants_are_sane() {
        const _: () = assert!(ARENA_MAX >= 1);
        const _: () = assert!(TRIM_THRESHOLD > 0);
    }

    #[test]
    fn env_override_rejects_invalid_values() {
        // Unique names so a parallel test run cannot collide with the
        // glibc tunables the tuning function itself reads.
        std::env::set_var("ESUYO_ALLOC_TUNE_TEST_BAD", "notanumber");
        assert_eq!(env_override("ESUYO_ALLOC_TUNE_TEST_BAD"), None);
        std::env::set_var("ESUYO_ALLOC_TUNE_TEST_BAD", "0");
        assert_eq!(env_override("ESUYO_ALLOC_TUNE_TEST_BAD"), None);
        std::env::set_var("ESUYO_ALLOC_TUNE_TEST_BAD", "-3");
        assert_eq!(env_override("ESUYO_ALLOC_TUNE_TEST_BAD"), None);
        std::env::set_var("ESUYO_ALLOC_TUNE_TEST_BAD", "7");
        assert_eq!(env_override("ESUYO_ALLOC_TUNE_TEST_BAD"), Some(7));
        std::env::remove_var("ESUYO_ALLOC_TUNE_TEST_BAD");
        assert_eq!(env_override("ESUYO_ALLOC_TUNE_TEST_BAD"), None);
    }

    #[test]
    fn tune_is_idempotent_and_applies_on_linux() {
        // Call twice: mallopt with valid values must succeed (rc=1) on
        // Linux/glibc, and be a harmless no-op elsewhere. In the test
        // process glibc tunables from the environment may legitimately
        // skip a knob (rc=0), which must not flip between calls.
        std::env::remove_var("MALLOC_ARENA_MAX");
        std::env::remove_var("MALLOC_TRIM_THRESHOLD_");
        let a = tune_glibc_allocator();
        let b = tune_glibc_allocator();
        assert_eq!(a, b);
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        {
            assert_eq!(a.arena_max_rc, 1, "M_ARENA_MAX mallopt refused");
            assert_eq!(a.trim_threshold_rc, 1, "M_TRIM_THRESHOLD mallopt refused");
        }
        #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
        assert_eq!(a, TuneReport::default());
    }

    #[test]
    fn init_tuning_runs_once_without_panic() {
        init_allocator_tuning();
        init_allocator_tuning();
    }
}
