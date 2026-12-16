//! Authentication attempt throttling (review-wirefuzz M-4, redesigned
//! in round 4 - see `docs/design/AUTH-THROTTLE.md`).
//!
//! Every password-bearing door (PostgreSQL wire, gateway, replication
//! handshake) shares this tracker. The round-4 redesign rests on one
//! rule: **only a failed attempt pays a delay**. Callers verify the
//! credentials first (no pre-auth reservation, no sleep before the
//! check); a correct login therefore succeeds immediately no matter
//! how many wrong attempts from the same IP, or against the same
//! username, are in flight or queued. A failed attempt calls
//! [`AuthThrottle::claim_failure`], which atomically claims the next
//! backoff slot for its source IP (and its `(IP, username)` pair) and
//! returns how long the caller must sleep *before sending the
//! failure response*.
//!
//! Bounds:
//!
//! * The per-IP delay doubles per consecutive failure
//!   (`base, 2*base, 4*base, ...`), capped at
//!   [`ThrottleConfig::max_delay`] (default 30 s). Because the wait
//!   is computed from the failure count at claim time - not
//!   accumulated onto a shared `next_allowed` queue - no single
//!   failure ever waits longer than the cap, and correct logins
//!   never wait at all.
//! * The per-`(IP, username)` delay uses the same shape capped at
//!   [`ThrottleConfig::user_max_delay`] (default 2 s). There is no
//!   global per-username key any more: an attacker on another
//!   address cannot delay a victim's attempts from their own
//!   address (correct or not), and the user-level component can
//!   never grow past its cap.
//! * At most [`ThrottleConfig::max_outstanding`] (default 8) delayed
//!   failures per IP may be sleeping at once. A failure claimed
//!   while that many are outstanding is refused immediately with
//!   [`FailureDecision::TooMany`] - the caller sends the standard
//!   too-many-attempts error without holding a task in a sleep.
//!   Parallel bursts therefore cannot turn N concurrent attempts
//!   into N free guesses: the slot claim is atomic, the first
//!   failures are staggered by the backoff, and the rest are
//!   refused outright.
//! * A successful login resets the failure counters for its IP and
//!   `(IP, username)` pair. Delayed failures already in flight keep
//!   their permits (and their slot in the outstanding count) until
//!   they wake and are answered; the reset does not resurrect or
//!   shorten them, and their completion does not re-count.
//!
//! Configuration comes from the environment (the same pattern as the
//! memory-limit knobs): `ESUYO_AUTH_THROTTLE=off` disables it,
//! `ESUYO_AUTH_THROTTLE_THRESHOLD`, `ESUYO_AUTH_THROTTLE_BASE_MS`,
//! `ESUYO_AUTH_THROTTLE_MAX_MS`, `ESUYO_AUTH_THROTTLE_USER_MAX_MS` and
//! `ESUYO_AUTH_THROTTLE_MAX_OUTSTANDING` tune the shape. Defaults:
//! threshold 5, base 1 s doubling to a 30 s IP cap, 2 s
//! `(IP, username)` cap, at most 8 outstanding delayed failures.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy)]
pub struct ThrottleConfig {
    pub enabled: bool,
    pub threshold: u32,
    pub base_delay: Duration,
    pub max_delay: Duration,
    pub user_max_delay: Duration,
    /// Maximum delayed failures allowed to be sleeping at once per
    /// source IP. Further failures are refused immediately.
    pub max_outstanding: u32,
}

impl Default for ThrottleConfig {
    fn default() -> Self {
        ThrottleConfig {
            enabled: true,
            threshold: 5,
            base_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(30),
            user_max_delay: Duration::from_secs(2),
            max_outstanding: 8,
        }
    }
}

/// Read the throttle configuration from the environment. Unknown or
/// malformed values fall back to the defaults (throttling stays on).
pub fn config_from_env() -> ThrottleConfig {
    let mut cfg = ThrottleConfig::default();
    if let Ok(v) = std::env::var("ESUYO_AUTH_THROTTLE") {
        let v = v.trim().to_ascii_lowercase();
        if v == "off" || v == "0" || v == "false" || v == "no" {
            cfg.enabled = false;
        }
    }
    let parse = |name: &str| -> Option<u64> { std::env::var(name).ok()?.trim().parse().ok() };
    if let Some(n) = parse("ESUYO_AUTH_THROTTLE_THRESHOLD") {
        cfg.threshold = n.max(1) as u32;
    }
    if let Some(n) = parse("ESUYO_AUTH_THROTTLE_BASE_MS") {
        cfg.base_delay = Duration::from_millis(n);
    }
    if let Some(n) = parse("ESUYO_AUTH_THROTTLE_MAX_MS") {
        cfg.max_delay = Duration::from_millis(n);
    }
    if let Some(n) = parse("ESUYO_AUTH_THROTTLE_USER_MAX_MS") {
        cfg.user_max_delay = Duration::from_millis(n);
    }
    if let Some(n) = parse("ESUYO_AUTH_THROTTLE_MAX_OUTSTANDING") {
        cfg.max_outstanding = n.max(1) as u32;
    }
    cfg
}

/// Standard message for a failure refused because the per-IP queue
/// of delayed failures is full. Callers on the PG/gateway doors send
/// it with SQLSTATE `53300`; the replication handshake sends it as
/// the handshake error text.
pub const TOO_MANY_ATTEMPTS_MESSAGE: &str = "too many authentication attempts; retry later";

#[derive(Debug, Clone, Copy)]
struct FailState {
    fails: u32,
    /// Delayed failures claimed but not yet answered (sleeping).
    outstanding: u32,
    last_seen: Instant,
}

impl FailState {
    fn fresh(now: Instant) -> Self {
        FailState {
            fails: 0,
            outstanding: 0,
            last_seen: now,
        }
    }
}

#[derive(Default)]
struct ThrottleState {
    by_ip: HashMap<IpAddr, FailState>,
    /// Per-(IP, username) state. Keyed by pair - never globally by
    /// username - so one address cannot poison another's attempts.
    by_pair: HashMap<(IpAddr, String), FailState>,
}

struct Inner {
    cfg: ThrottleConfig,
    state: Mutex<ThrottleState>,
}

/// RAII handle for one claimed delayed failure. Dropping it (after
/// the caller has slept and sent the failure response, or if the
/// task is cancelled) releases the failure's slot in the per-IP
/// outstanding count. Zero-delay claims are disarmed: they never
/// occupy the queue.
pub struct FailurePermit {
    inner: Option<Arc<Inner>>,
    ip: IpAddr,
}

impl FailurePermit {
    fn disarmed() -> Self {
        FailurePermit {
            inner: None,
            ip: IpAddr::from([0, 0, 0, 0]),
        }
    }

    /// Release the slot now (equivalent to dropping the permit).
    pub fn complete(mut self) {
        if let Some(inner) = self.inner.take() {
            Self::release(&inner, self.ip);
        }
    }

    fn release(inner: &Inner, ip: IpAddr) {
        if let Ok(mut st) = inner.state.lock() {
            if let Some(s) = st.by_ip.get_mut(&ip) {
                s.outstanding = s.outstanding.saturating_sub(1);
                let prune = s.outstanding == 0 && s.fails == 0;
                if prune {
                    st.by_ip.remove(&ip);
                }
            }
        }
    }
}

impl Drop for FailurePermit {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            Self::release(&inner, self.ip);
        }
    }
}

/// Outcome of [`AuthThrottle::claim_failure`] for a verified-failed
/// attempt.
pub enum FailureDecision {
    /// Sleep for the duration (holding the permit), then send the
    /// ordinary authentication-failure response.
    Delayed(Duration, FailurePermit),
    /// The per-IP queue of delayed failures is full: send
    /// [`TOO_MANY_ATTEMPTS_MESSAGE`] immediately, without sleeping.
    TooMany,
}

/// Per-server authentication throttle. Cheap to clone behind an
/// `Arc`; all state lives in one mutex-guarded map pair inside an
/// `Arc` (shared with outstanding-failure permits). Entries for
/// addresses/pairs that later succeed are removed once no delayed
/// failure is in flight; stale entries are pruned opportunistically
/// when the maps grow large.
pub struct AuthThrottle {
    inner: Arc<Inner>,
}

impl AuthThrottle {
    pub fn new(cfg: ThrottleConfig) -> Self {
        AuthThrottle {
            inner: Arc::new(Inner {
                cfg,
                state: Mutex::new(ThrottleState::default()),
            }),
        }
    }

    pub fn from_env() -> Self {
        AuthThrottle::new(config_from_env())
    }

    pub fn enabled(&self) -> bool {
        self.inner.cfg.enabled
    }

    /// Delay charged to the `fails`-th consecutive failure (the
    /// count after incrementing for this failure): zero up to the
    /// threshold, then base, 2*base, 4*base, ... capped at `cap`.
    /// Sequential failures therefore observe
    /// `0,0,0,0,0,1s,2s,4s,...` with the defaults, and a parallel
    /// burst claims `1s,2s,4s,...` in claim order - each wait is
    /// measured from its own claim instant and never exceeds `cap`.
    fn failure_backoff(fails: u32, threshold: u32, base: Duration, cap: Duration) -> Duration {
        if fails <= threshold {
            return Duration::ZERO;
        }
        let shift = (fails - threshold - 1).min(16);
        let mult = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
        let scaled = base.checked_mul(mult as u32).unwrap_or(cap);
        scaled.min(cap)
    }

    /// Exponential backoff for the `fails`-th consecutive failure
    /// in the old next-attempt sense (kept for the legacy
    /// `record_failure`/`delay_for` pair): zero below the
    /// threshold, then base, 2*base, 4*base, ..., capped at `cap`.
    fn backoff(fails: u32, threshold: u32, base: Duration, cap: Duration) -> Duration {
        if fails < threshold {
            return Duration::ZERO;
        }
        let shift = (fails - threshold).min(16);
        let mult = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
        let scaled = base.checked_mul(mult as u32).unwrap_or(cap);
        scaled.min(cap)
    }

    /// Peek: the delay a failing attempt from `ip` as `user` would
    /// be charged if it failed right now (max of the per-IP and
    /// per-(IP, username) backoffs for the next failure count).
    /// Does not claim a slot and never accounts a correct login -
    /// correct attempts do not call this at all.
    pub fn delay_for(&self, ip: IpAddr, user: &str) -> Duration {
        if !self.inner.cfg.enabled {
            return Duration::ZERO;
        }
        let cfg = &self.inner.cfg;
        let Ok(st) = self.inner.state.lock() else {
            return Duration::ZERO;
        };
        let mut wait = Duration::ZERO;
        if let Some(s) = st.by_ip.get(&ip) {
            // backoff(fails) == failure_backoff(fails+1): the wait
            // the *next* failing attempt would pay.
            wait = wait.max(Self::backoff(
                s.fails,
                cfg.threshold,
                cfg.base_delay,
                cfg.max_delay,
            ));
        }
        if !user.is_empty() {
            if let Some(s) = st.by_pair.get(&(ip, user.to_string())) {
                wait = wait.max(Self::backoff(
                    s.fails,
                    cfg.threshold,
                    cfg.base_delay,
                    cfg.user_max_delay,
                ));
            }
        }
        wait
    }

    /// Claim the failure slot for an attempt whose credentials have
    /// already been verified and found wrong. This is the ONLY
    /// entry point that charges a delay, and it must be called
    /// after the credential check fails - never before it - so a
    /// correct password always takes the fast path. Callers sleep
    /// for the returned duration (holding the permit) before
    /// sending the failure response; on
    /// [`FailureDecision::TooMany`] they send
    /// [`TOO_MANY_ATTEMPTS_MESSAGE`] immediately instead.
    pub fn claim_failure(&self, ip: IpAddr, user: &str) -> FailureDecision {
        self.claim_failure_at(ip, user, Instant::now())
    }

    fn claim_failure_at(&self, ip: IpAddr, user: &str, now: Instant) -> FailureDecision {
        let cfg = &self.inner.cfg;
        if !cfg.enabled {
            return FailureDecision::Delayed(Duration::ZERO, FailurePermit::disarmed());
        }
        let Ok(mut st) = self.inner.state.lock() else {
            return FailureDecision::Delayed(Duration::ZERO, FailurePermit::disarmed());
        };
        self.prune_locked(&mut st, now);
        // Queue cap first: a full queue refuses without consuming a
        // slot or a failure count, and without holding a task.
        let ip_outstanding = st.by_ip.get(&ip).map_or(0, |s| s.outstanding);
        if ip_outstanding >= cfg.max_outstanding {
            return FailureDecision::TooMany;
        }
        let ip_state = st.by_ip.entry(ip).or_insert_with(|| FailState::fresh(now));
        ip_state.fails = ip_state.fails.saturating_add(1);
        ip_state.last_seen = now;
        let ip_wait =
            Self::failure_backoff(ip_state.fails, cfg.threshold, cfg.base_delay, cfg.max_delay);
        let mut wait = ip_wait;
        if !user.is_empty() {
            let pair = st
                .by_pair
                .entry((ip, user.to_string()))
                .or_insert_with(|| FailState::fresh(now));
            pair.fails = pair.fails.saturating_add(1);
            pair.last_seen = now;
            let pair_wait = Self::failure_backoff(
                pair.fails,
                cfg.threshold,
                cfg.base_delay,
                cfg.user_max_delay,
            );
            wait = wait.max(pair_wait.min(cfg.user_max_delay));
        }
        if wait.is_zero() {
            FailureDecision::Delayed(wait, FailurePermit::disarmed())
        } else {
            if let Some(s) = st.by_ip.get_mut(&ip) {
                s.outstanding = s.outstanding.saturating_add(1);
            }
            FailureDecision::Delayed(
                wait,
                FailurePermit {
                    inner: Some(Arc::clone(&self.inner)),
                    ip,
                },
            )
        }
    }

    /// Record a failed attempt from `ip` as `user` (legacy
    /// counting API, kept for callers/tests that count without
    /// delaying the response). Prefer [`Self::claim_failure`] at
    /// the three authentication doors, which also returns the
    /// delay and enforces the outstanding cap.
    pub fn record_failure(&self, ip: IpAddr, user: &str) {
        if !self.inner.cfg.enabled {
            return;
        }
        let now = Instant::now();
        if let Ok(mut st) = self.inner.state.lock() {
            self.prune_locked(&mut st, now);
            let s = st.by_ip.entry(ip).or_insert_with(|| FailState::fresh(now));
            s.fails = s.fails.saturating_add(1);
            s.last_seen = now;
            if !user.is_empty() {
                let p = st
                    .by_pair
                    .entry((ip, user.to_string()))
                    .or_insert_with(|| FailState::fresh(now));
                p.fails = p.fails.saturating_add(1);
                p.last_seen = now;
            }
        }
    }

    /// A successful login resets the failure counters for `ip` and
    /// `(ip, user)`. Delayed failures already in flight are not
    /// themselves reset: their permits keep their outstanding slots
    /// until they wake, are answered, and drop.
    pub fn record_success(&self, ip: IpAddr, user: &str) {
        if let Ok(mut st) = self.inner.state.lock() {
            let now = Instant::now();
            if let Some(s) = st.by_ip.get_mut(&ip) {
                s.fails = 0;
                s.last_seen = now;
                if s.outstanding == 0 {
                    st.by_ip.remove(&ip);
                }
            }
            if !user.is_empty() {
                st.by_pair.remove(&(ip, user.to_string()));
            }
        }
    }

    /// Number of delayed failures currently sleeping for `ip`
    /// (observability/tests).
    pub fn outstanding_for(&self, ip: IpAddr) -> u32 {
        self.inner
            .state
            .lock()
            .map(|st| st.by_ip.get(&ip).map_or(0, |s| s.outstanding))
            .unwrap_or(0)
    }

    /// Drop long-expired entries so one-off scanners cannot grow
    /// the maps without bound. Runs only when a map is already
    /// large; entries with failures in flight are never pruned.
    fn prune_locked(&self, st: &mut ThrottleState, now: Instant) {
        const PRUNE_AT: usize = 10_000;
        if st.by_ip.len() >= PRUNE_AT {
            st.by_ip
                .retain(|_, s| s.outstanding > 0 || (s.fails > 0 && !Self::still_expired(s, now)));
        }
        if st.by_pair.len() >= PRUNE_AT {
            st.by_pair
                .retain(|_, s| s.fails > 0 && !Self::still_expired(s, now));
        }
    }

    fn still_expired(s: &FailState, now: Instant) -> bool {
        // Entries whose last failure is older than an hour carry no
        // useful throttle memory; zero-count entries are expired by
        // definition (record_success removes them when idle).
        s.fails == 0 || now.saturating_duration_since(s.last_seen) > Duration::from_secs(3600)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_cfg() -> ThrottleConfig {
        ThrottleConfig {
            enabled: true,
            threshold: 5,
            base_delay: Duration::from_millis(100),
            max_delay: Duration::from_secs(30),
            user_max_delay: Duration::from_millis(200),
            max_outstanding: 8,
        }
    }

    fn addr(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn backoff_starts_after_threshold_and_doubles_to_cap() {
        let t = AuthThrottle::new(test_cfg());
        let ip = addr("198.51.100.7");
        for _ in 0..4 {
            t.record_failure(ip, "alice");
            assert_eq!(t.delay_for(ip, "alice"), Duration::ZERO);
        }
        t.record_failure(ip, "alice"); // 5th
        let d = t.delay_for(ip, "alice");
        assert!(
            d > Duration::ZERO && d <= Duration::from_millis(100),
            "{d:?}"
        );
        for _ in 0..20 {
            t.record_failure(ip, "alice");
        }
        let d = t.delay_for(ip, "alice");
        // IP cap is 30 s, but the username cap is softer; the IP
        // key dominates for this source.
        assert!(d > Duration::from_secs(5), "{d:?}");
    }

    #[test]
    fn other_ip_is_not_locked_out_or_delayed_by_attacker() {
        let t = AuthThrottle::new(test_cfg());
        let attacker = addr("198.51.100.9");
        let victim_home = addr("203.0.113.4");
        for _ in 0..10 {
            t.record_failure(attacker, "alice");
        }
        // Round 4: the per-username key is now per-(IP, username),
        // so the victim's own address sees no delay at all - not
        // even the old soft 200 ms. Correct logins never claim a
        // slot in the first place (see claim tests below).
        assert_eq!(t.delay_for(victim_home, "alice"), Duration::ZERO);
        match t.claim_failure(victim_home, "alice") {
            FailureDecision::Delayed(w, permit) => {
                assert_eq!(w, Duration::ZERO, "other-IP first failure is free");
                permit.complete();
            }
            FailureDecision::TooMany => panic!("fresh IP must not be refused"),
        }
        assert!(
            t.delay_for(attacker, "alice") > Duration::from_millis(200),
            "attacker IP must be hard-delayed"
        );
    }

    #[test]
    fn success_resets_counters() {
        let t = AuthThrottle::new(test_cfg());
        let ip = addr("198.51.100.11");
        for _ in 0..8 {
            t.record_failure(ip, "bob");
        }
        assert!(t.delay_for(ip, "bob") > Duration::ZERO);
        t.record_success(ip, "bob");
        assert_eq!(t.delay_for(ip, "bob"), Duration::ZERO);
    }

    #[test]
    fn claim_staggers_parallel_burst_and_pays_only_failures() {
        // Round 4: corrections of the reserve_for regression. The
        // first `threshold` failures are free; each further claimed
        // failure pays the next doubling backoff measured from its
        // own claim, so parallel waits stagger (1,2,4,... x base)
        // instead of sharing one slot - and a correct login (which
        // never calls claim_failure) is unaffected entirely.
        let t = AuthThrottle::new(test_cfg());
        let ip = addr("198.51.100.20");
        let now = Instant::now();
        let mut permits = Vec::new();
        let mut waits = Vec::new();
        for _ in 0..5 {
            match t.claim_failure_at(ip, "alice", now) {
                FailureDecision::Delayed(w, p) => {
                    assert_eq!(w, Duration::ZERO);
                    permits.push(p);
                }
                FailureDecision::TooMany => panic!("pre-threshold must not refuse"),
            }
        }
        let mut prev = Duration::ZERO;
        for _ in 0..3 {
            match t.claim_failure_at(ip, "alice", now) {
                FailureDecision::Delayed(w, p) => {
                    assert!(w > prev, "waits must stagger: {prev:?} < {w:?}");
                    assert!(
                        w <= Duration::from_secs(30),
                        "per-failure wait bounded by IP cap: {w:?}"
                    );
                    prev = w;
                    waits.push(w);
                    permits.push(p);
                }
                FailureDecision::TooMany => panic!("within cap must delay, not refuse"),
            }
        }
        assert!(waits.len() == 3);
        // Empty-username attempts still get the per-IP delay.
        let ip2 = addr("198.51.100.21");
        for _ in 0..6 {
            t.record_failure(ip2, "");
        }
        assert!(
            t.delay_for(ip2, "") > Duration::ZERO,
            "empty user must still be IP-delayed"
        );
        match t.claim_failure(ip2, "") {
            FailureDecision::Delayed(w, p) => {
                assert!(w > Duration::ZERO, "empty user must still claim");
                p.complete();
            }
            FailureDecision::TooMany => panic!("single claim must not refuse"),
        }
    }

    #[test]
    fn user_component_never_exceeds_user_cap_and_never_accumulates() {
        // Even after a long same-pair failure run, the wait a
        // failure pays is at most the IP cap, and the pair
        // component alone (fresh IP fails reset by a success for a
        // different user on the same IP) never exceeds
        // user_max_delay - the old reserve_for accumulation
        // (2 s x N queued) is gone by construction.
        let t = AuthThrottle::new(test_cfg());
        let ip = addr("198.51.100.30");
        let now = Instant::now();
        for _ in 0..40 {
            match t.claim_failure_at(ip, "alice", now) {
                FailureDecision::Delayed(_, p) => p.complete(),
                FailureDecision::TooMany => panic!("permits completed; queue drains"),
            }
            // A different user's success resets the IP counter but
            // not alice's pair counter.
            t.record_success(ip, "bob");
        }
        // alice's pair count is high; her next wait is the pair
        // component, capped at user_max_delay (200 ms here).
        match t.claim_failure_at(ip, "alice", now) {
            FailureDecision::Delayed(w, p) => {
                assert!(
                    w <= Duration::from_millis(200),
                    "pair wait must never exceed user cap, got {w:?}"
                );
                p.complete();
            }
            FailureDecision::TooMany => panic!("queue drained; must delay"),
        }
    }

    #[test]
    fn outstanding_cap_refuses_beyond_k_and_recovers_on_release() {
        let mut cfg = test_cfg();
        cfg.max_outstanding = 3;
        let t = AuthThrottle::new(cfg);
        let ip = addr("198.51.100.40");
        let now = Instant::now();
        // Five free failures (threshold), kept permits disarmed.
        for _ in 0..5 {
            match t.claim_failure_at(ip, "alice", now) {
                FailureDecision::Delayed(w, p) => {
                    assert_eq!(w, Duration::ZERO);
                    p.complete();
                }
                FailureDecision::TooMany => panic!("pre-threshold must not refuse"),
            }
        }
        // Three delayed failures fill the queue (K=3).
        let mut held = Vec::new();
        for _ in 0..3 {
            match t.claim_failure_at(ip, "alice", now) {
                FailureDecision::Delayed(w, p) => {
                    assert!(w > Duration::ZERO);
                    held.push(p);
                }
                FailureDecision::TooMany => panic!("within cap must delay"),
            }
        }
        assert_eq!(t.outstanding_for(ip), 3);
        // The next failure is refused immediately, consuming no slot.
        assert!(matches!(
            t.claim_failure_at(ip, "alice", now),
            FailureDecision::TooMany
        ));
        // Releasing one sleeping failure frees a slot.
        held.pop().expect("permit").complete();
        assert_eq!(t.outstanding_for(ip), 2);
        match t.claim_failure_at(ip, "alice", now) {
            FailureDecision::Delayed(w, p) => {
                assert!(w > Duration::ZERO);
                p.complete();
            }
            FailureDecision::TooMany => panic!("freed slot must be claimable"),
        }
        drop(held);
        assert_eq!(t.outstanding_for(ip), 0);
    }

    #[test]
    fn success_resets_fails_but_not_in_flight_outstanding() {
        let t = AuthThrottle::new(test_cfg());
        let ip = addr("198.51.100.50");
        let now = Instant::now();
        // Drive into delayed territory, holding one permit.
        let mut held: Option<FailurePermit> = None;
        for _ in 0..7 {
            match t.claim_failure_at(ip, "alice", now) {
                FailureDecision::Delayed(_, p) => {
                    held = Some(p);
                }
                FailureDecision::TooMany => panic!("must delay within cap"),
            }
        }
        let held = held.expect("a claimed permit");
        assert_eq!(t.outstanding_for(ip), 1);
        // A correct login from the same IP/user resets the failure
        // counters immediately; the in-flight delayed failure is
        // not itself reset (its permit still occupies its slot).
        t.record_success(ip, "alice");
        assert_eq!(t.delay_for(ip, "alice"), Duration::ZERO, "fails reset");
        assert_eq!(
            t.outstanding_for(ip),
            1,
            "in-flight failure keeps its outstanding slot"
        );
        // The next failure starts from a clean counter (free).
        match t.claim_failure_at(ip, "alice", now) {
            FailureDecision::Delayed(w, p) => {
                assert_eq!(w, Duration::ZERO);
                p.complete();
            }
            FailureDecision::TooMany => panic!("queue has room"),
        }
        held.complete();
        assert_eq!(t.outstanding_for(ip), 0);
    }

    #[test]
    fn disabled_throttle_never_delays() {
        let mut c = test_cfg();
        c.enabled = false;
        let t = AuthThrottle::new(c);
        let ip = addr("198.51.100.12");
        for _ in 0..20 {
            t.record_failure(ip, "carol");
        }
        assert_eq!(t.delay_for(ip, "carol"), Duration::ZERO);
        match t.claim_failure(ip, "carol") {
            FailureDecision::Delayed(w, p) => {
                assert_eq!(w, Duration::ZERO);
                p.complete();
            }
            FailureDecision::TooMany => panic!("disabled must never refuse"),
        }
    }
}
