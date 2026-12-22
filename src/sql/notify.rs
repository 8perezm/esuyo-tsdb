//! `LISTEN`/`UNLISTEN`/`NOTIFY` hub (PostgreSQL semantics, node-local).
//!
//! Subscriptions and pending deliveries are keyed by pgwire session
//! id (`seq_session_id`). The wire layer drains a session's pending
//! notifications between frontend messages and while the client is
//! idle, sending them as `NotificationResponse` (`'A'`) messages.
//!
//! Transaction rules (PostgreSQL): a `NOTIFY` issued inside an
//! explicit transaction is queued in the transaction's staging
//! state (see `explicit_tx.rs`) and only published to listening
//! sessions at COMMIT; a ROLLBACK (or COMMIT of a failed block)
//! drops it. Duplicate (channel, payload) pairs collapse within
//! one transaction. Payloads are capped at 8000 bytes.
//!
//! Replication: notifications are *local to the node that executed
//! `NOTIFY`* — they are never written to the WAL/Raft log and never
//! forwarded to replicas or followers, exactly like PostgreSQL
//! standbys, which do not deliver notifications generated on the
//! primary. A listener attached to a replica therefore only sees
//! notifications issued on that replica (replicas refuse writes,
//! so in practice: none).

use std::cell::RefCell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::error::{Error, Result};

/// PostgreSQL's maximum `NOTIFY` payload length in bytes.
pub const MAX_PAYLOAD_BYTES: usize = 8000;
/// Channel names are truncated to PostgreSQL's identifier length
/// (`NAMEDATALEN - 1` = 63 bytes), as for other identifiers.
pub const MAX_CHANNEL_BYTES: usize = 63;
/// Per-listener pending-delivery cap in bytes. Beyond it, new
/// notifications for that listener are dropped (the listener is
/// not reading); other listeners are unaffected.
const PER_SESSION_PENDING_CAP_BYTES: usize = 8 * 1024 * 1024;
/// Global pending-delivery cap that `pg_notification_queue_usage()`
/// reports against (usage is clamped to `0.0..=1.0`).
const GLOBAL_QUEUE_CAP_BYTES: u64 = 64 * 1024 * 1024;

/// Truncate a channel name to 63 bytes on a char boundary.
pub fn normalize_channel(channel: &str) -> String {
    if channel.len() <= MAX_CHANNEL_BYTES {
        return channel.to_string();
    }
    let mut end = MAX_CHANNEL_BYTES;
    while end > 0 && !channel.is_char_boundary(end) {
        end -= 1;
    }
    channel[..end].to_string()
}

/// Validate a payload against PostgreSQL's 8000-byte limit.
pub fn validate_payload(payload: &str) -> Result<()> {
    if payload.len() > MAX_PAYLOAD_BYTES {
        return Err(Error::PayloadTooLong);
    }
    Ok(())
}

/// One queued `NotificationResponse`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notification {
    /// Backend pid of the notifying session (0 for embedded callers
    /// without a wire session).
    pub pid: i32,
    pub channel: String,
    pub payload: String,
}

#[derive(Default)]
struct SessionNotify {
    channels: HashSet<String>,
    pending: VecDeque<Notification>,
    pending_bytes: usize,
    /// Whether the one-line cap-drop warning has been logged for
    /// this session (review: stalled-listener drops are counted
    /// and logged once, never per notification).
    cap_drop_logged: bool,
}

#[derive(Default)]
struct HubState {
    sessions: HashMap<u64, SessionNotify>,
    /// Sessions currently inside an explicit transaction block
    /// (mirrors the engine's explicit-tx registry so the hub can
    /// stage notifications without an engine handle).
    tx_active: HashSet<u64>,
    /// Per-transaction staged notifications, in issue order,
    /// duplicates (channel, payload) collapsed. Published at
    /// COMMIT, dropped at ROLLBACK.
    tx_pending: HashMap<u64, Vec<(String, String)>>,
    /// Per-transaction staged LISTEN/UNLISTEN operations. As in
    /// PostgreSQL they take effect only at COMMIT (a ROLLBACK
    /// discards them); outside a block they apply immediately.
    tx_listen_ops: HashMap<u64, Vec<ListenOp>>,
}

/// A staged subscription change inside a transaction block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListenOp {
    Listen(String),
    Unlisten(Option<String>),
}

/// Process-local (per-[`Engine`](crate::Engine)) subscription hub.
#[derive(Default)]
pub struct NotifyHub {
    inner: Mutex<HubState>,
    /// Notifications dropped because a listener's pending queue
    /// was at the per-session cap (stalled listener). Counted
    /// here; logged once per session at first drop.
    cap_dropped: AtomicU64,
}

impl NotifyHub {
    fn lock(&self) -> std::sync::MutexGuard<'_, HubState> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Mark `session_id` inside an explicit block (BEGIN).
    pub fn tx_begin(&self, session_id: u64) {
        let mut st = self.lock();
        st.tx_active.insert(session_id);
        st.tx_pending.entry(session_id).or_default();
        st.tx_listen_ops.entry(session_id).or_default();
    }

    /// Whether `session_id` is inside an explicit block.
    pub fn tx_is_active(&self, session_id: u64) -> bool {
        self.lock().tx_active.contains(&session_id)
    }

    /// Stage one notification for the session's open block
    /// (duplicates collapse, order preserved).
    pub fn tx_stage(&self, session_id: u64, channel: &str, payload: &str) {
        let mut st = self.lock();
        let v = st.tx_pending.entry(session_id).or_default();
        let item = (normalize_channel(channel), payload.to_string());
        if !v.contains(&item) {
            v.push(item);
        }
    }

    /// Number of notifications staged for the session's block
    /// (savepoint snapshots).
    pub fn tx_len(&self, session_id: u64) -> usize {
        self.lock()
            .tx_pending
            .get(&session_id)
            .map_or(0, |v| v.len())
    }

    /// Truncate the session's staged notifications and listen
    /// ops (ROLLBACK TO SAVEPOINT).
    pub fn tx_truncate(&self, session_id: u64, len: usize, listen_len: usize) {
        let mut st = self.lock();
        if let Some(v) = st.tx_pending.get_mut(&session_id) {
            v.truncate(len);
        }
        if let Some(v) = st.tx_listen_ops.get_mut(&session_id) {
            v.truncate(listen_len);
        }
    }

    /// Staged listen-op count (savepoint snapshots).
    pub fn tx_listen_len(&self, session_id: u64) -> usize {
        self.lock()
            .tx_listen_ops
            .get(&session_id)
            .map_or(0, |v| v.len())
    }

    /// End the session's block and take its staged notifications
    /// and listen ops (COMMIT: apply/publish on success; the
    /// caller decides — on failure use [`Self::tx_discard`]
    /// semantics by simply dropping the taken values).
    pub fn tx_take(&self, session_id: u64) -> (Vec<(String, String)>, Vec<ListenOp>) {
        let mut st = self.lock();
        st.tx_active.remove(&session_id);
        (
            st.tx_pending.remove(&session_id).unwrap_or_default(),
            st.tx_listen_ops.remove(&session_id).unwrap_or_default(),
        )
    }

    /// End the session's block, dropping staged notifications
    /// (ROLLBACK / disconnect).
    pub fn tx_discard(&self, session_id: u64) {
        let mut st = self.lock();
        st.tx_active.remove(&session_id);
        st.tx_pending.remove(&session_id);
        st.tx_listen_ops.remove(&session_id);
    }

    /// Apply staged listen ops for `session_id` (at COMMIT,
    /// before publishing the block's notifications).
    pub fn apply_listen_ops(&self, session_id: u64, ops: &[ListenOp]) {
        let mut st = self.lock();
        for op in ops {
            match op {
                ListenOp::Listen(ch) => {
                    let ch = normalize_channel(ch);
                    st.sessions
                        .entry(session_id)
                        .or_default()
                        .channels
                        .insert(ch);
                }
                ListenOp::Unlisten(None) => {
                    if let Some(s) = st.sessions.get_mut(&session_id) {
                        s.channels.clear();
                        s.pending.clear();
                        s.pending_bytes = 0;
                    }
                }
                ListenOp::Unlisten(Some(ch)) => {
                    let ch = normalize_channel(ch);
                    if let Some(s) = st.sessions.get_mut(&session_id) {
                        s.channels.remove(&ch);
                        let mut dropped = 0usize;
                        s.pending.retain(|n| {
                            if n.channel == ch {
                                dropped += n.channel.len() + n.payload.len() + 16;
                                false
                            } else {
                                true
                            }
                        });
                        s.pending_bytes = s.pending_bytes.saturating_sub(dropped);
                    }
                }
            }
        }
    }

    /// Subscribe `session_id` to `channel` (idempotent). Inside
    /// an explicit block the subscription is staged and takes
    /// effect at COMMIT (PostgreSQL semantics).
    pub fn listen(&self, session_id: u64, channel: &str) {
        let channel = normalize_channel(channel);
        let mut st = self.lock();
        if st.tx_active.contains(&session_id) {
            st.tx_listen_ops
                .entry(session_id)
                .or_default()
                .push(ListenOp::Listen(channel));
            return;
        }
        st.sessions
            .entry(session_id)
            .or_default()
            .channels
            .insert(channel);
    }

    /// Unsubscribe from `channel`, or from every channel when
    /// `channel` is `None` (`UNLISTEN *`). Pending deliveries for
    /// channels no longer listened to are discarded, as in
    /// PostgreSQL (a notification already queued for delivery to
    /// this session is dropped when the listener goes away; the
    /// wire layer drains between statements so the window is the
    /// current statement cycle).
    pub fn unlisten(&self, session_id: u64, channel: Option<&str>) {
        let mut state = self.lock();
        if state.tx_active.contains(&session_id) {
            state
                .tx_listen_ops
                .entry(session_id)
                .or_default()
                .push(ListenOp::Unlisten(channel.map(normalize_channel)));
            return;
        }
        let Some(s) = state.sessions.get_mut(&session_id) else {
            return;
        };
        match channel {
            None => {
                s.channels.clear();
                s.pending.clear();
                s.pending_bytes = 0;
            }
            Some(ch) => {
                let ch = normalize_channel(ch);
                s.channels.remove(&ch);
                let mut dropped = 0usize;
                s.pending.retain(|n| {
                    if n.channel == ch {
                        dropped += n.channel.len() + n.payload.len() + 16;
                        false
                    } else {
                        true
                    }
                });
                s.pending_bytes = s.pending_bytes.saturating_sub(dropped);
            }
        }
    }

    /// Channels `session_id` currently listens to, sorted.
    pub fn listening_channels(&self, session_id: u64) -> Vec<String> {
        let state = self.lock();
        match state.sessions.get(&session_id) {
            Some(s) => {
                let mut v: Vec<String> = s.channels.iter().cloned().collect();
                v.sort();
                v
            }
            None => Vec::new(),
        }
    }

    /// Deliver one notification to every listening session
    /// (including the sender's own session when it listens, as in
    /// PostgreSQL). Returns how many sessions it was queued for.
    pub fn publish(&self, pid: i32, channel: &str, payload: &str) -> usize {
        let channel = normalize_channel(channel);
        let mut delivered = 0usize;
        let mut state = self.lock();
        for s in state.sessions.values_mut() {
            if !s.channels.contains(&channel) {
                continue;
            }
            let size = channel.len() + payload.len() + 16;
            if s.pending_bytes.saturating_add(size) > PER_SESSION_PENDING_CAP_BYTES {
                // Stalled listener: drop for this session only —
                // memory stays bounded by the cap and notifiers
                // never block. Count every drop; log once per
                // session (review: queue-cap drop observability).
                self.cap_dropped.fetch_add(1, Ordering::Relaxed);
                if !s.cap_drop_logged {
                    s.cap_drop_logged = true;
                    eprintln!(
                        "[esuyo-notify] LISTEN pending queue full for a session; \
                         dropping notifications for that listener until it drains \
                         (cap {PER_SESSION_PENDING_CAP_BYTES} bytes)"
                    );
                }
                continue;
            }
            s.pending.push_back(Notification {
                pid,
                channel: channel.clone(),
                payload: payload.to_string(),
            });
            s.pending_bytes += size;
            delivered += 1;
        }
        delivered
    }

    /// Take every pending notification for `session_id`, in order.
    pub fn drain(&self, session_id: u64) -> Vec<Notification> {
        let mut state = self.lock();
        match state.sessions.get_mut(&session_id) {
            Some(s) => {
                s.pending_bytes = 0;
                s.pending.drain(..).collect()
            }
            None => Vec::new(),
        }
    }

    /// Forget a disconnected session entirely.
    pub fn remove_session(&self, session_id: u64) {
        let mut state = self.lock();
        state.sessions.remove(&session_id);
        state.tx_active.remove(&session_id);
        state.tx_pending.remove(&session_id);
        state.tx_listen_ops.remove(&session_id);
    }

    /// Total pending bytes across all listeners.
    pub fn pending_bytes(&self) -> u64 {
        self.lock()
            .sessions
            .values()
            .map(|s| s.pending_bytes as u64)
            .sum()
    }

    /// Notifications dropped so far because a listening
    /// session's pending queue was at the per-session cap
    /// (stalled listeners). Bounded-memory proof for operators:
    /// this counter only ever grows when delivery was refused.
    pub fn cap_dropped(&self) -> u64 {
        self.cap_dropped.load(Ordering::Relaxed)
    }

    /// `pg_notification_queue_usage()`: fraction of the global
    /// queue capacity currently occupied, in `0.0..=1.0`.
    pub fn queue_usage(&self) -> f64 {
        let used = self.pending_bytes() as f64;
        (used / GLOBAL_QUEUE_CAP_BYTES as f64).clamp(0.0, 1.0)
    }
}

thread_local! {
    /// The notify hub of the engine whose statement is executing
    /// on this thread, so scalar-function evaluation
    /// (`pg_notify(...)`) — which has no engine handle — reaches
    /// the right hub. Set by `Engine::execute_parsed_inner` for
    /// the statement's duration, and re-entered per chunk task by
    /// `run_select` (#247 carry): chunk evaluation on rayon or
    /// writer-lane pool threads inherits it there, so `pg_notify`
    /// publishing/staging lands in the calling session's hub
    /// (keyed by the carried session id) on every pool. Parallel
    /// paths that evaluate expressions outside `run_select`'s
    /// carry still see `None` and `pg_notify` is a no-op there.
    static CURRENT_HUB: RefCell<Option<Arc<NotifyHub>>> = const { RefCell::new(None) };
}

/// Guard restoring the previous thread-local hub on drop.
pub(crate) struct HubGuard(Option<Arc<NotifyHub>>);

/// Install `hub` as this thread's current statement hub.
pub(crate) fn enter_hub(hub: &Arc<NotifyHub>) -> HubGuard {
    CURRENT_HUB.with(|c| {
        let prev = c.borrow_mut().replace(Arc::clone(hub));
        HubGuard(prev)
    })
}

/// The hub installed by [`enter_hub`], if any.
pub(crate) fn current_hub() -> Option<Arc<NotifyHub>> {
    CURRENT_HUB.with(|c| c.borrow().clone())
}

impl Drop for HubGuard {
    fn drop(&mut self) {
        CURRENT_HUB.with(|c| {
            *c.borrow_mut() = self.0.take();
        });
    }
}

impl crate::Engine {
    /// Subscribe `session_id` (wire layer) to `channel`.
    pub(crate) fn notify_listen(&self, session_id: u64, channel: &str) {
        self.notify_hub.listen(session_id, channel);
    }

    /// Unsubscribe (`None` = all channels).
    pub(crate) fn notify_unlisten(&self, session_id: u64, channel: Option<&str>) {
        self.notify_hub.unlisten(session_id, channel);
    }

    /// Channels the calling session listens to, sorted.
    pub(crate) fn notify_listening_current(&self) -> Vec<String> {
        let sid = crate::sql::sequences::current_session_id();
        self.notify_hub.listening_channels(sid)
    }

    /// Drain pending notifications for a wire session.
    pub(crate) fn notify_drain(&self, session_id: u64) -> Vec<Notification> {
        self.notify_hub.drain(session_id)
    }

    /// Forget a wire session's subscriptions (disconnect cleanup).
    pub(crate) fn notify_remove_session(&self, session_id: u64) {
        self.notify_hub.remove_session(session_id);
    }

    /// Emit one notification for an explicit wire session
    /// (the `NOTIFY` statement path): staged when the session is
    /// inside a block, delivered immediately otherwise.
    pub(crate) fn publish_notification_for(
        &self,
        session_id: u64,
        pid: i32,
        channel: &str,
        payload: &str,
    ) -> Result<()> {
        validate_payload(payload)?;
        let channel = normalize_channel(channel);
        if channel.is_empty() {
            return Err(Error::TypeError(
                "channel name must not be empty".to_string(),
            ));
        }
        if self.notify_hub.tx_is_active(session_id) {
            self.notify_hub.tx_stage(session_id, &channel, payload);
        } else {
            self.notify_hub.publish(pid, &channel, payload);
        }
        Ok(())
    }

    /// Notifications dropped engine-wide because a listening
    /// session's pending queue hit the per-session cap
    /// (stalled listener; see `NotifyHub::cap_dropped`).
    pub fn notify_cap_dropped_count(&self) -> u64 {
        self.notify_hub.cap_dropped()
    }

    /// Publish already-validated notifications (explicit COMMIT).
    pub(crate) fn publish_notifications(&self, pid: i32, notifications: &[(String, String)]) {
        for (channel, payload) in notifications {
            self.notify_hub.publish(pid, channel, payload);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hub_delivers_only_to_listeners_and_drains_in_order() {
        let hub = NotifyHub::default();
        hub.listen(1, "Trades");
        hub.listen(2, "quotes");
        hub.listen(1, "trades"); // duplicate subscribe is idempotent
        assert_eq!(hub.publish(9, "trades", "a"), 1);
        assert_eq!(hub.publish(9, "quotes", "b"), 1);
        assert_eq!(hub.publish(9, "other", "c"), 0);
        let got = hub.drain(1);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].channel, "trades");
        assert_eq!(got[0].payload, "a");
        assert_eq!(got[0].pid, 9);
        assert!(hub.drain(1).is_empty(), "drain empties the queue");
        assert_eq!(hub.drain(2).len(), 1);
        assert_eq!(
            hub.listening_channels(1),
            vec!["Trades".to_string(), "trades".to_string()]
        );
    }

    #[test]
    fn unlisten_all_and_one_drop_pending() {
        let hub = NotifyHub::default();
        hub.listen(1, "a");
        hub.listen(1, "b");
        hub.publish(0, "a", "1");
        hub.publish(0, "b", "2");
        hub.unlisten(1, Some("a"));
        let got = hub.drain(1);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].channel, "b");
        hub.publish(0, "b", "3");
        hub.unlisten(1, None);
        assert!(hub.drain(1).is_empty());
        assert!(hub.listening_channels(1).is_empty());
    }

    #[test]
    fn payload_limit_and_channel_truncation() {
        assert!(validate_payload(&"x".repeat(MAX_PAYLOAD_BYTES)).is_ok());
        assert!(matches!(
            validate_payload(&"x".repeat(MAX_PAYLOAD_BYTES + 1)),
            Err(Error::PayloadTooLong)
        ));
        let long = "c".repeat(100);
        assert_eq!(normalize_channel(&long).len(), MAX_CHANNEL_BYTES);
    }

    #[test]
    fn stalled_listener_queue_cap_drops_counted_and_bounded() {
        // Review: a listener that never drains must stay bounded
        // by the per-session cap, drops must be counted (the
        // notifier itself never blocks or fails), and a healthy
        // second listener keeps receiving.
        let hub = NotifyHub::default();
        hub.listen(1, "c"); // stalled: never drained below
        hub.listen(2, "c"); // healthy
        let payload = "x".repeat(MAX_PAYLOAD_BYTES);
        let mut sent = 0usize;
        while hub.cap_dropped() == 0 && sent < 5000 {
            hub.publish(9, "c", &payload);
            sent += 1;
            hub.drain(2); // healthy listener keeps up
        }
        assert!(hub.cap_dropped() > 0, "cap drops must be counted");
        assert!(
            hub.pending_bytes() <= PER_SESSION_PENDING_CAP_BYTES as u64,
            "stalled queue must stay within the cap, got {}",
            hub.pending_bytes()
        );
        // Further full-size publishes still refuse (and count)
        // for the stalled session only; the healthy one is
        // unaffected. (A full-size payload is used because the
        // headroom left after the first drop is by construction
        // smaller than one such entry, while a tiny payload
        // might still fit under the cap.)
        let before = hub.cap_dropped();
        assert_eq!(
            hub.publish(9, "c", &payload),
            1,
            "only the healthy listener"
        );
        assert_eq!(hub.cap_dropped(), before + 1);
        // Draining the stalled session frees its budget again.
        let drained = hub.drain(1);
        assert!(!drained.is_empty());
        assert_eq!(hub.publish(9, "c", "after-drain"), 2);
    }

    #[test]
    fn queue_usage_scales_and_clamps() {
        let hub = NotifyHub::default();
        assert_eq!(hub.queue_usage(), 0.0);
        hub.listen(1, "a");
        hub.publish(0, "a", &"x".repeat(1024));
        let u = hub.queue_usage();
        assert!(u > 0.0 && u <= 1.0, "usage {u}");
        hub.remove_session(1);
        assert_eq!(hub.queue_usage(), 0.0);
    }
}
