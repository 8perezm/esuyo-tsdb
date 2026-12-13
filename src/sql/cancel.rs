//! Cooperative per-statement cancellation.
//!
//! One [`CancelToken`] is created per statement (the PG layer creates
//! one per query/parametrised execute and arms a watcher that calls
//! [`CancelToken::cancel`] when a `CancelRequest` arrives; a token may
//! instead carry a deadline for `statement_timeout`). The blocking
//! engine thread checks the token at chunk granularity — per
//! partition, per chunk task, per chunk of rows in sequential loops,
//! never per row on hot paths — and aborts with
//! [`Error::Cancelled`](crate::Error::Cancelled), which the PG layer
//! maps to SQLSTATE `57014`.
//!
//! A token is shared (`Arc<CancelToken>`) between the watcher/async
//! side that cancels and the (possibly rayon-parallel) engine tasks
//! that observe it. The uncancellable library path
//! ([`Engine::execute`](crate::Engine::execute)) passes `None`
//! everywhere, so checks compile down to a predictable
//! `None` branch per chunk.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::error::{Error, Result};

/// Per-statement cancellation token: an explicit cancel flag plus an
/// optional deadline (Unix-epoch nanoseconds, `0` = no deadline).
#[derive(Debug)]
pub struct CancelToken {
    cancelled: AtomicBool,
    deadline_nanos: AtomicU64,
}

impl Default for CancelToken {
    fn default() -> Self {
        Self::new()
    }
}

impl PartialEq for CancelToken {
    fn eq(&self, other: &Self) -> bool {
        self.cancelled.load(Ordering::Relaxed) == other.cancelled.load(Ordering::Relaxed)
            && self.deadline_nanos.load(Ordering::Relaxed)
                == other.deadline_nanos.load(Ordering::Relaxed)
    }
}

impl Eq for CancelToken {}

fn now_unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

impl CancelToken {
    /// A token with no deadline; cancel it via [`CancelToken::cancel`].
    pub fn new() -> Self {
        CancelToken {
            cancelled: AtomicBool::new(false),
            deadline_nanos: AtomicU64::new(0),
        }
    }

    /// A token that expires `timeout` from now (an already-elapsed
    /// duration expires immediately).
    pub fn with_timeout(timeout: Duration) -> Self {
        let nanos = u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX);
        CancelToken {
            cancelled: AtomicBool::new(false),
            deadline_nanos: AtomicU64::new(now_unix_nanos().saturating_add(nanos).max(1)),
        }
    }

    /// Request cancellation (idempotent): the next
    /// [`check`](CancelToken::check) on any thread fails with
    /// [`Error::Cancelled`]`("user request")`.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Relaxed);
    }

    /// Whether cancellation was requested explicitly or the deadline
    /// has passed. Costs a clock read only when a deadline is set.
    pub fn is_cancelled(&self) -> bool {
        if self.cancelled.load(Ordering::Relaxed) {
            return true;
        }
        let deadline = self.deadline_nanos.load(Ordering::Relaxed);
        deadline != 0 && now_unix_nanos() >= deadline
    }

    /// Time until the deadline, if one is set and has not passed.
    pub fn remaining(&self) -> Option<Duration> {
        let deadline = self.deadline_nanos.load(Ordering::Relaxed);
        if deadline == 0 {
            return None;
        }
        let now = now_unix_nanos();
        if now >= deadline {
            Some(Duration::ZERO)
        } else {
            Some(Duration::from_nanos(deadline - now))
        }
    }

    /// Fail with [`Error::Cancelled`] if this statement was cancelled
    /// by the user or its deadline has passed; `Ok(())` otherwise.
    /// Call at chunk granularity only (per partition / per chunk
    /// task / per chunk of rows), never per row.
    pub fn check(&self) -> Result<()> {
        if self.cancelled.load(Ordering::Relaxed) {
            return Err(Error::Cancelled("user request"));
        }
        let deadline = self.deadline_nanos.load(Ordering::Relaxed);
        if deadline != 0 && now_unix_nanos() >= deadline {
            return Err(Error::Cancelled("statement timeout"));
        }
        Ok(())
    }
}

/// [`check_token`] for an optional token: `None` (the default library
/// path) is a no-op.
#[inline]
pub(crate) fn check_token(token: Option<&CancelToken>) -> Result<()> {
    match token {
        Some(t) => t.check(),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flag_cancel_and_deadline() {
        let t = CancelToken::new();
        assert!(t.check().is_ok());
        assert!(!t.is_cancelled());
        assert!(t.remaining().is_none());
        t.cancel();
        assert!(t.is_cancelled());
        assert!(matches!(t.check(), Err(Error::Cancelled("user request"))));

        let expired = CancelToken::with_timeout(Duration::ZERO);
        assert!(expired.is_cancelled());
        assert_eq!(expired.remaining(), Some(Duration::ZERO));
        assert!(matches!(
            expired.check(),
            Err(Error::Cancelled("statement timeout"))
        ));

        let future = CancelToken::with_timeout(Duration::from_secs(60));
        assert!(future.check().is_ok());
        assert!(future.remaining().is_some_and(|d| !d.is_zero()));
        assert!(check_token(None).is_ok());
        assert!(check_token(Some(&future)).is_ok());
    }
}
