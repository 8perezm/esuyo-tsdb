//! Server-level values exposed by PostgreSQL compatibility functions.
//!
//! These are process-wide facts (start time, recovery role) or a cheap
//! monotonic transaction id. They live in their own module so the
//! planner/executor only needs match arms; no existing function body is
//! reshaped. Embedded (non-server) callers still get truthful answers:
//! the start time falls back to the time of the first call and the role
//! is standalone unless a server marked it otherwise.

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static STARTED_NS: AtomicI64 = AtomicI64::new(0);
static IN_RECOVERY: AtomicBool = AtomicBool::new(false);
static NEXT_XID: AtomicU64 = AtomicU64::new(1);
static LISTEN_PORT: AtomicU64 = AtomicU64::new(0);

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

/// Called by the PostgreSQL frontend when a server starts, after
/// the listener is bound: `listen_port` is the *bound* port (never
/// the requested 0), the one value every port report reads (#547).
pub(crate) fn mark_started(in_recovery: bool, listen_port: u16) {
    STARTED_NS.store(now_ns(), Ordering::Relaxed);
    IN_RECOVERY.store(in_recovery, Ordering::Relaxed);
    LISTEN_PORT.store(u64::from(listen_port), Ordering::Relaxed);
}

/// The bound listen port recorded at server start, if no server
/// has started in this process (embedded callers).
pub(crate) fn listen_port() -> Option<u16> {
    match u16::try_from(LISTEN_PORT.load(Ordering::Relaxed)) {
        Ok(0) | Err(_) => None,
        Ok(port) => Some(port),
    }
}

pub(crate) fn in_recovery() -> bool {
    IN_RECOVERY.load(Ordering::Relaxed)
}

pub(crate) fn postmaster_start_ns() -> i64 {
    let ns = STARTED_NS.load(Ordering::Relaxed);
    if ns == 0 {
        now_ns()
    } else {
        ns
    }
}

/// A monotonically increasing, never-reused id for this process. It is
/// deliberately not the clustered commit sequence (which is a separate
/// concept); it is enough for client introspection that only compares
/// ids for inequality/ordering.
pub(crate) fn next_xact_id() -> i64 {
    NEXT_XID.fetch_add(1, Ordering::Relaxed) as i64
}
