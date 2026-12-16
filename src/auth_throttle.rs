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
//!   [`ThrottleConfig::user_max_delay`] (default 2 s).
//! * Round 5 (review-wirefuzz5 F1): a **global per-username**
//!   failure counter (all source addresses together) adds two
//!   failure-only layers, so spreading guesses over many IPs no
//!   longer buys a fresh free allowance per address:
//!   (i) an exponential backoff starting after
//!   [`ThrottleConfig::global_threshold`] (default 10) failures
//!   within an idle-decay window of
//!   [`ThrottleConfig::global_window`] (default 10 min - the
//!   counter resets after that long with no failure for the
//!   username), doubling from `base_delay` to the same
//!   `user_max_delay` cap (2 s); and (ii) a GCRA-style rate limit
//!   of [`ThrottleConfig::global_rate_per_sec`] (default 20)
//!   failure *responses* per second per username with a burst
//!   allowance of `global_threshold`, queued in slots spaced
//!   `1/rate` apart. At most
//!   [`ThrottleConfig::global_max_outstanding`] (default 64)
//!   delayed failures per username may be sleeping across all
//!   addresses; beyond that a failure is refused immediately with
//!   53300. Crucially both layers are charged **only after a
//!   verified failure**, to the failure response: a credential
//!   check that succeeds never calls `claim_failure`, never waits
//!   on any of these counters or slots, and so an attacker
//!   anywhere still cannot delay or refuse a correct login. The
//!   price is that a victim's own *wrong* attempts (typos) may be
//!   delayed by up to the user cap / queue horizon - bounded,
//!   never a lockout of a correct password.
//! * Success semantics (F1 trade-off + F3): `record_success`
//!   removes only the `(IP, username)` pair counter, **halves**
//!   (does not zero) the per-IP counter, and halves (does not
//!   zero) that username's global counter and its GCRA debt.
//!   Zeroing would hand an attacker who can trigger one victim
//!   login a completely fresh guess allowance; halving keeps a
//!   deep attack in backoff (40 -> 20 -> 10 ...). An attacker who
//!   knows the correct password needs no guesses either way. A
//!   valid account for a *different* username therefore cannot
//!   reset the IP backoff against another account (F3: halves at
//!   most, never zeroes), and cannot touch the other account's
//!   pair or global counters at all.
//! * Hard memory caps: each map (`by_ip`, `by_pair`, `by_user`)
//!   is capped at [`ThrottleConfig::max_tracked`] entries
//!   (default 50,000; F2). Inserting a new key at the cap evicts
//!   a batch of the oldest idle entries (no delayed failures in
//!   flight) down to 90% of the cap, in one scan per batch - the
//!   maps are hard-bounded, not merely TTL-bounded (the 1 h TTL
//!   prune remains as well). Eviction is the documented cost: an
//!   attacker flooding 50k distinct usernames can evict a
//!   victim's global counter (oldest idle first); that only
//!   matters while the flood continues, and correct logins are
//!   never affected.
//! * No enumeration oracle (F1 requirement): the global key is
//!   the *presented* username string, whether or not such an
//!   account exists. Unknown and known usernames accumulate the
//!   same counters, the same GCRA slots and the same delays for
//!   the same presented string; the delay depends only on the
//!   presented string's failure history, never on existence.
//! * At most [`ThrottleConfig::max_outstanding`] (default 8) delayed
//!   failures per IP may be sleeping at once. A failure claimed
//!   while that many are outstanding is refused immediately with
//!   [`FailureDecision::TooMany`] - the caller sends the standard
//!   too-many-attempts error without holding a task in a sleep.
//!   Parallel bursts therefore cannot turn N concurrent attempts
//!   into N free guesses: the slot claim is atomic, the first
//!   failures are staggered by the backoff, and the rest are
//!   refused outright.
//! * A successful login removes its `(IP, username)` pair counter
//!   and halves the per-IP and global per-username counters (F3
//!   above). Delayed failures already in flight keep their
//!   permits (and their slots in the outstanding counts) until
//!   they wake and are answered; the success does not resurrect
//!   or shorten them, and their completion does not re-count.
//!
//! Configuration comes from the environment (the same pattern as the
//! memory-limit knobs): `ESUYO_AUTH_THROTTLE=off` disables it,
//! `ESUYO_AUTH_THROTTLE_THRESHOLD`, `ESUYO_AUTH_THROTTLE_BASE_MS`,
//! `ESUYO_AUTH_THROTTLE_MAX_MS`, `ESUYO_AUTH_THROTTLE_USER_MAX_MS` and
//! `ESUYO_AUTH_THROTTLE_MAX_OUTSTANDING` tune the shape;
//! `ESUYO_AUTH_THROTTLE_GLOBAL_THRESHOLD`,
//! `ESUYO_AUTH_THROTTLE_GLOBAL_WINDOW_SECS`,
//! `ESUYO_AUTH_THROTTLE_GLOBAL_RATE_PER_SEC` (0 disables only the
//! rate layer), `ESUYO_AUTH_THROTTLE_GLOBAL_MAX_OUTSTANDING` and
//! `ESUYO_AUTH_THROTTLE_MAX_TRACKED` tune the round-5 global layer
//! and the hard caps. Defaults: threshold 5, base 1 s doubling to
//! a 30 s IP cap, 2 s `(IP, username)` / global cap, at most 8
//! outstanding delayed failures per IP, global threshold 10
//! within a 10 min idle window, global rate 20/s with at most 64
//! queued delayed failures per username, 50,000 tracked entries
//! per map.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Hard cap applied to each tracking map when a config carries 0.
pub const DEFAULT_MAX_TRACKED: usize = 50_000;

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
    /// Global per-username layer (round 5, F1): failures across all
    /// source IPs for one presented username. The backoff starts
    /// after this many failures (default 10) and the GCRA burst
    /// allowance is this many immediate failure responses.
    pub global_threshold: u32,
    /// Idle decay for the global counter: with no failure for this
    /// username for this long (default 10 min) the counter and its
    /// GCRA debt reset on the next failure.
    pub global_window: Duration,
    /// Global failure-response rate per username (default 20/s);
    /// 0 disables only this rate layer (the exponential backoff
    /// still applies). Slots are spaced `1/rate` apart.
    pub global_rate_per_sec: u32,
    /// Maximum delayed failures for one username sleeping at once
    /// across all source IPs (default 64). Beyond that, failures
    /// are refused immediately with 53300.
    pub global_max_outstanding: u32,
    /// Hard cap on tracked entries in *each* map (by-IP, by-pair,
    /// by-username; default 50,000). Inserting at the cap evicts
    /// the oldest idle entries in a batch down to 90% of the cap.
    /// 0 falls back to [`DEFAULT_MAX_TRACKED`].
    pub max_tracked: usize,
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
            global_threshold: 10,
            global_window: Duration::from_secs(600),
            global_rate_per_sec: 20,
            global_max_outstanding: 64,
            max_tracked: DEFAULT_MAX_TRACKED,
        }
    }
}

impl ThrottleConfig {
    fn tracked_cap(&self) -> usize {
        if self.max_tracked == 0 {
            DEFAULT_MAX_TRACKED
        } else {
            self.max_tracked
        }
    }

    /// Spacing between global failure-response slots, if the rate
    /// layer is enabled.
    fn global_interval(&self) -> Option<Duration> {
        if self.global_rate_per_sec == 0 {
            None
        } else {
            Some(Duration::from_secs(1) / self.global_rate_per_sec)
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
    if let Some(n) = parse("ESUYO_AUTH_THROTTLE_GLOBAL_THRESHOLD") {
        cfg.global_threshold = n.max(1) as u32;
    }
    if let Some(n) = parse("ESUYO_AUTH_THROTTLE_GLOBAL_WINDOW_SECS") {
        if n > 0 {
            cfg.global_window = Duration::from_secs(n);
        }
    }
    if let Some(n) = parse("ESUYO_AUTH_THROTTLE_GLOBAL_RATE_PER_SEC") {
        cfg.global_rate_per_sec = n.min(u32::MAX as u64) as u32;
    }
    if let Some(n) = parse("ESUYO_AUTH_THROTTLE_GLOBAL_MAX_OUTSTANDING") {
        cfg.global_max_outstanding = n.max(1) as u32;
    }
    if let Some(n) = parse("ESUYO_AUTH_THROTTLE_MAX_TRACKED") {
        if n > 0 {
            cfg.max_tracked = n.min(usize::MAX as u64) as usize;
        }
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

/// Global per-username state (round 5, F1): all source addresses
/// together. Keyed by the *presented* username string, known or
/// unknown, so the shape is existence-independent.
#[derive(Clone)]
struct GlobalFailState {
    fails: u32,
    /// Delayed failures claimed but not yet answered (sleeping),
    /// across all source IPs for this username.
    outstanding: u32,
    last_seen: Instant,
    /// GCRA theoretical arrival time for the rate layer: each
    /// claimed failure advances it by one slot interval; the
    /// earliest response time is `tat - burst_tolerance`.
    tat: Instant,
}

impl GlobalFailState {
    fn fresh(now: Instant) -> Self {
        GlobalFailState {
            fails: 0,
            outstanding: 0,
            last_seen: now,
            tat: now,
        }
    }
}

#[derive(Default)]
struct ThrottleState {
    by_ip: HashMap<IpAddr, FailState>,
    /// Per-(IP, username) state.
    by_pair: HashMap<(IpAddr, String), FailState>,
    /// Global per-username state (round 5): failure-only backoff
    /// and rate limiting across all source addresses. Never
    /// consulted for a credential check that succeeds.
    by_user: HashMap<String, GlobalFailState>,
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
    /// Global per-username key charged for this permit, if any
    /// (armed permits for a non-empty username).
    user: Option<String>,
}

impl FailurePermit {
    fn disarmed() -> Self {
        FailurePermit {
            inner: None,
            ip: IpAddr::from([0, 0, 0, 0]),
            user: None,
        }
    }

    /// Release the slot now (equivalent to dropping the permit).
    pub fn complete(mut self) {
        if let Some(inner) = self.inner.take() {
            Self::release(&inner, self.ip, self.user.as_deref());
        }
    }

    fn release(inner: &Inner, ip: IpAddr, user: Option<&str>) {
        if let Ok(mut st) = inner.state.lock() {
            if let Some(s) = st.by_ip.get_mut(&ip) {
                s.outstanding = s.outstanding.saturating_sub(1);
                let prune = s.outstanding == 0 && s.fails == 0;
                if prune {
                    st.by_ip.remove(&ip);
                }
            }
            if let Some(user) = user {
                if let Some(s) = st.by_user.get_mut(user) {
                    s.outstanding = s.outstanding.saturating_sub(1);
                    let prune = s.outstanding == 0 && s.fails == 0;
                    if prune {
                        st.by_user.remove(user);
                    }
                }
            }
        }
    }
}

impl Drop for FailurePermit {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            Self::release(&inner, self.ip, self.user.as_deref());
        }
    }
}

/// Outcome of [`AuthThrottle::claim_failure`] for a verified-failed
/// attempt.
pub enum FailureDecision {
    /// Sleep for the duration (holding the permit), then send the
    /// ordinary authentication-failure response.
    Delayed(Duration, FailurePermit),
    /// The per-IP queue, or the global per-username queue, of
    /// delayed failures is full: send [`TOO_MANY_ATTEMPTS_MESSAGE`]
    /// immediately, without sleeping.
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

    /// Idle decay for a global entry, applied mutably on the next
    /// failure (and virtually in `delay_for`): no failure for
    /// `global_window` resets the counter and clears rate debt.
    fn decay_global(s: &mut GlobalFailState, now: Instant, cfg: &ThrottleConfig) {
        if !cfg.global_window.is_zero()
            && now.saturating_duration_since(s.last_seen) >= cfg.global_window
        {
            s.fails = 0;
            if s.tat < now {
                s.tat = now;
            }
        }
    }

    /// GCRA candidate response time for a global failure claimed
    /// at `now` with exponential backoff `backoff`, advancing
    /// `tat` by one slot. Burst tolerance is
    /// `(global_threshold - 1)` intervals, so the first
    /// `global_threshold` failures in a burst are not rate-delayed.
    fn global_candidate(
        tat: &mut Instant,
        now: Instant,
        backoff: Duration,
        cfg: &ThrottleConfig,
    ) -> Instant {
        let backoff_at = now.checked_add(backoff).unwrap_or(now);
        let Some(interval) = cfg.global_interval() else {
            return backoff_at;
        };
        let burst = cfg.global_threshold.saturating_sub(1);
        let tolerance = interval.checked_mul(burst).unwrap_or(Duration::ZERO);
        let rate_at = tat.checked_sub(tolerance).unwrap_or(backoff_at).max(now);
        let candidate = backoff_at.max(rate_at);
        let advanced = (*tat).max(candidate);
        *tat = advanced.checked_add(interval).unwrap_or(advanced);
        candidate
    }

    /// Peek (without advancing the GCRA debt) at the earliest
    /// response time a global failure claimed at `now` would get.
    fn global_candidate_peek(
        s: &GlobalFailState,
        now: Instant,
        backoff: Duration,
        cfg: &ThrottleConfig,
    ) -> Instant {
        let backoff_at = now.checked_add(backoff).unwrap_or(now);
        let Some(interval) = cfg.global_interval() else {
            return backoff_at;
        };
        let burst = cfg.global_threshold.saturating_sub(1);
        let tolerance = interval.checked_mul(burst).unwrap_or(Duration::ZERO);
        let rate_at = s.tat.checked_sub(tolerance).unwrap_or(backoff_at).max(now);
        backoff_at.max(rate_at)
    }

    /// Peek: the delay a failing attempt from `ip` as `user` would
    /// be charged if it failed right now (max of the per-IP,
    /// per-(IP, username) and global per-username backoffs / rate
    /// slots for the next failure). Does not claim a slot and
    /// never accounts a correct login - correct attempts do not
    /// call this at all.
    pub fn delay_for(&self, ip: IpAddr, user: &str) -> Duration {
        self.delay_for_at(ip, user, Instant::now())
    }

    fn delay_for_at(&self, ip: IpAddr, user: &str, now: Instant) -> Duration {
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
            if let Some(s) = st.by_user.get(user) {
                let idle_expired = !cfg.global_window.is_zero()
                    && now.saturating_duration_since(s.last_seen) >= cfg.global_window;
                if !idle_expired {
                    let backoff = Self::backoff(
                        s.fails,
                        cfg.global_threshold,
                        cfg.base_delay,
                        cfg.user_max_delay,
                    );
                    let candidate = Self::global_candidate_peek(s, now, backoff, cfg);
                    wait = wait.max(candidate.saturating_duration_since(now));
                }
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
        // Queue caps first: a full queue refuses without consuming
        // a slot or a failure count, and without holding a task.
        // The global per-username cap (round 5, F1) is checked the
        // same way, across all source IPs.
        let ip_outstanding = st.by_ip.get(&ip).map_or(0, |s| s.outstanding);
        if ip_outstanding >= cfg.max_outstanding {
            return FailureDecision::TooMany;
        }
        if !user.is_empty() {
            if let Some(s) = st.by_user.get(user) {
                if s.outstanding >= cfg.global_max_outstanding {
                    return FailureDecision::TooMany;
                }
            }
        }
        self.enforce_caps_locked(&mut st, ip, user, now);
        let ip_state = st.by_ip.entry(ip).or_insert_with(|| FailState::fresh(now));
        ip_state.fails = ip_state.fails.saturating_add(1);
        ip_state.last_seen = now;
        let ip_wait =
            Self::failure_backoff(ip_state.fails, cfg.threshold, cfg.base_delay, cfg.max_delay);
        let mut wait = ip_wait;
        let mut global_tracked = false;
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
            // Global per-username layer (F1): exponential backoff
            // past `global_threshold` plus GCRA rate slots, charged
            // only to this failure response. A correct login never
            // reaches here.
            let gs = st
                .by_user
                .entry(user.to_string())
                .or_insert_with(|| GlobalFailState::fresh(now));
            global_tracked = true;
            Self::decay_global(gs, now, cfg);
            gs.fails = gs.fails.saturating_add(1);
            gs.last_seen = now;
            let global_backoff = Self::failure_backoff(
                gs.fails,
                cfg.global_threshold,
                cfg.base_delay,
                cfg.user_max_delay,
            );
            let candidate = Self::global_candidate(&mut gs.tat, now, global_backoff, cfg);
            wait = wait.max(candidate.saturating_duration_since(now));
        }
        if wait.is_zero() {
            FailureDecision::Delayed(wait, FailurePermit::disarmed())
        } else {
            if let Some(s) = st.by_ip.get_mut(&ip) {
                s.outstanding = s.outstanding.saturating_add(1);
            }
            if global_tracked {
                if let Some(s) = st.by_user.get_mut(user) {
                    s.outstanding = s.outstanding.saturating_add(1);
                }
            }
            FailureDecision::Delayed(
                wait,
                FailurePermit {
                    inner: Some(Arc::clone(&self.inner)),
                    ip,
                    user: if global_tracked && !user.is_empty() {
                        Some(user.to_string())
                    } else {
                        None
                    },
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
        self.record_failure_at(ip, user, Instant::now());
    }

    fn record_failure_at(&self, ip: IpAddr, user: &str, now: Instant) {
        let cfg = &self.inner.cfg;
        if !cfg.enabled {
            return;
        }
        if let Ok(mut st) = self.inner.state.lock() {
            self.prune_locked(&mut st, now);
            self.enforce_caps_locked(&mut st, ip, user, now);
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
                // Global counter + GCRA debt advance exactly as in
                // `claim_failure` (without holding a task).
                let gs = st
                    .by_user
                    .entry(user.to_string())
                    .or_insert_with(|| GlobalFailState::fresh(now));
                Self::decay_global(gs, now, cfg);
                gs.fails = gs.fails.saturating_add(1);
                gs.last_seen = now;
                let backoff = Self::failure_backoff(
                    gs.fails,
                    cfg.global_threshold,
                    cfg.base_delay,
                    cfg.user_max_delay,
                );
                let _ = Self::global_candidate(&mut gs.tat, now, backoff, cfg);
            }
        }
    }

    /// A successful login: removes only the `(ip, user)` pair
    /// counter, **halves** the per-IP counter (F3 - a valid
    /// low-privilege account on the same IP must not zero the
    /// backoff against another account), and halves - does not
    /// zero - that username's global counter and GCRA debt (F1
    /// trade-off, see the module docs). Delayed failures already
    /// in flight are not themselves reset: their permits keep
    /// their outstanding slots until they wake, are answered, and
    /// drop. A correct login itself never waits on any of this.
    pub fn record_success(&self, ip: IpAddr, user: &str) {
        self.record_success_at(ip, user, Instant::now());
    }

    fn record_success_at(&self, ip: IpAddr, user: &str, now: Instant) {
        if let Ok(mut st) = self.inner.state.lock() {
            if let Some(s) = st.by_ip.get_mut(&ip) {
                s.fails /= 2;
                s.last_seen = now;
                if s.fails == 0 && s.outstanding == 0 {
                    st.by_ip.remove(&ip);
                }
            }
            if !user.is_empty() {
                st.by_pair.remove(&(ip, user.to_string()));
                let cfg = &self.inner.cfg;
                let mut remove_user = false;
                if let Some(s) = st.by_user.get_mut(user) {
                    Self::decay_global(s, now, cfg);
                    s.fails /= 2;
                    s.last_seen = now;
                    // Halve the outstanding GCRA debt toward now.
                    if s.tat > now {
                        let debt = s.tat.saturating_duration_since(now) / 2;
                        s.tat = now.checked_add(debt).unwrap_or(now);
                    }
                    remove_user = s.fails == 0 && s.outstanding == 0;
                }
                if remove_user {
                    st.by_user.remove(user);
                }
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

    /// Number of delayed failures currently sleeping for `user`
    /// across all source IPs (observability/tests).
    pub fn outstanding_for_user(&self, user: &str) -> u32 {
        self.inner
            .state
            .lock()
            .map(|st| st.by_user.get(user).map_or(0, |s| s.outstanding))
            .unwrap_or(0)
    }

    /// Tracked entry counts `(by_ip, by_pair, by_user)` for
    /// observability/tests; each is hard-capped at
    /// `max_tracked` (see module docs).
    pub fn tracked_entries(&self) -> (usize, usize, usize) {
        self.inner
            .state
            .lock()
            .map(|st| (st.by_ip.len(), st.by_pair.len(), st.by_user.len()))
            .unwrap_or((0, 0, 0))
    }

    /// Hard caps (F2): before inserting a *new* key into a map at
    /// its cap, evict a batch of the oldest idle entries down to
    /// 90% of the cap (one scan per batch, so a flood of distinct
    /// keys past the cap stays O(n) amortised-ish rather than a
    /// scan per insert). Idle means no delayed failure in flight.
    /// If every entry is active the insert proceeds anyway - that
    /// needs `cap` simultaneously sleeping failures, already
    /// bounded by connection limits.
    fn enforce_caps_locked(&self, st: &mut ThrottleState, ip: IpAddr, user: &str, _now: Instant) {
        let cap = self.inner.cfg.tracked_cap();
        if st.by_ip.len() >= cap && !st.by_ip.contains_key(&ip) {
            Self::evict_oldest_idle_ip(st, cap);
        }
        if user.is_empty() {
            return;
        }
        if st.by_pair.len() >= cap && !st.by_pair.contains_key(&(ip, user.to_string())) {
            Self::evict_oldest_idle_pair(st, cap);
        }
        if st.by_user.len() >= cap && !st.by_user.contains_key(user) {
            Self::evict_oldest_idle_user(st, cap);
        }
    }

    fn evict_oldest_idle_ip(st: &mut ThrottleState, cap: usize) {
        let target = (cap * 9 / 10).max(1);
        if st.by_ip.len() < cap {
            return;
        }
        let mut idle: Vec<(Instant, IpAddr)> = st
            .by_ip
            .iter()
            .filter(|(_, s)| s.outstanding == 0)
            .map(|(k, s)| (s.last_seen, *k))
            .collect();
        idle.sort_by_key(|(t, _)| *t);
        for (_, k) in idle {
            if st.by_ip.len() <= target {
                break;
            }
            st.by_ip.remove(&k);
        }
    }

    fn evict_oldest_idle_pair(st: &mut ThrottleState, cap: usize) {
        let target = (cap * 9 / 10).max(1);
        if st.by_pair.len() < cap {
            return;
        }
        let mut idle: Vec<(Instant, (IpAddr, String))> = st
            .by_pair
            .iter()
            .map(|(k, s)| (s.last_seen, k.clone()))
            .collect();
        idle.sort_by_key(|(t, _)| *t);
        for (_, k) in idle {
            if st.by_pair.len() <= target {
                break;
            }
            st.by_pair.remove(&k);
        }
    }

    fn evict_oldest_idle_user(st: &mut ThrottleState, cap: usize) {
        let target = (cap * 9 / 10).max(1);
        if st.by_user.len() < cap {
            return;
        }
        let mut idle: Vec<(Instant, String)> = st
            .by_user
            .iter()
            .filter(|(_, s)| s.outstanding == 0)
            .map(|(k, s)| (s.last_seen, k.clone()))
            .collect();
        idle.sort_by_key(|(t, _)| *t);
        for (_, k) in idle {
            if st.by_user.len() <= target {
                break;
            }
            st.by_user.remove(&k);
        }
    }

    /// Drop long-expired entries so one-off scanners cannot grow
    /// the maps without bound. Runs only when a map is already
    /// large; entries with failures in flight are never pruned.
    /// The hard caps in `enforce_caps_locked` bound the maps even
    /// when nothing has expired yet.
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
        if st.by_user.len() >= PRUNE_AT {
            st.by_user.retain(|_, s| {
                s.outstanding > 0
                    || (s.fails > 0
                        && now.saturating_duration_since(s.last_seen) <= Duration::from_secs(3600))
            });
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
            global_threshold: 10,
            global_window: Duration::from_secs(600),
            global_rate_per_sec: 20,
            global_max_outstanding: 64,
            max_tracked: DEFAULT_MAX_TRACKED,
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
    fn global_user_delay_applies_to_failures_from_any_ip_but_not_correct_logins() {
        // Round 5 (F1) supersedes the round-4 test of this name:
        // the global per-username counter now spans all source
        // IPs, so a *failing* attempt for alice from the victim's
        // own address IS delayed (bounded by the user cap) - that
        // is the distributed brute-force resistance. A *correct*
        // login still never claims a slot (it cannot be delayed
        // by construction: it never calls claim_failure), and a
        // victim success halves the global counter (see
        // `success_by_other_user...` for the deep-counter case).
        let t = AuthThrottle::new(test_cfg());
        let attacker = addr("198.51.100.9");
        let victim_home = addr("203.0.113.4");
        for _ in 0..10 {
            t.record_failure(attacker, "alice");
        }
        assert!(
            t.delay_for(victim_home, "alice") > Duration::ZERO,
            "global counter must delay a failure from a fresh IP"
        );
        match t.claim_failure(victim_home, "alice") {
            FailureDecision::Delayed(w, permit) => {
                assert!(
                    w > Duration::ZERO && w <= Duration::from_millis(200),
                    "first cross-IP failure pays only the global soft delay, got {w:?}"
                );
                permit.complete();
            }
            FailureDecision::TooMany => panic!("fresh IP must not be refused"),
        }
        assert!(
            t.delay_for(attacker, "alice") >= Duration::from_millis(200),
            "attacker IP must be hard-delayed"
        );
        // The victim's correct login (record_success) takes no
        // slot and reduces the global charge for later failures.
        t.record_success(victim_home, "alice");
        assert_eq!(
            t.delay_for(victim_home, "alice"),
            Duration::ZERO,
            "halved global counter (11 -> 5) is back under the threshold"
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
        // Even after a long same-pair failure run, the exponential
        // pair/global components never exceed user_max_delay (the
        // old reserve_for accumulation, 2 s x N queued, is gone).
        // Round 5 adds the GCRA rate layer on top: a burst claimed
        // at one instant is *spaced* 1/rate apart, so the wait for
        // a failure deep in a same-instant burst can exceed the
        // user cap by the queue horizon - bounded by
        // global_max_outstanding x interval + user cap, and only
        // ever charged to failure responses (a correct login
        // never claims, so it is unaffected by construction).
        let t = AuthThrottle::new(test_cfg());
        let ip = addr("198.51.100.30");
        let now = Instant::now();
        for _ in 0..40 {
            match t.claim_failure_at(ip, "alice", now) {
                FailureDecision::Delayed(_, p) => p.complete(),
                FailureDecision::TooMany => panic!("permits completed; queue drains"),
            }
            // A different user's success halves the IP counter but
            // leaves alice's pair and global counters alone (F3).
            t.record_success(ip, "bob");
        }
        match t.claim_failure_at(ip, "alice", now) {
            FailureDecision::Delayed(w, p) => {
                let horizon = Duration::from_millis(64 * 50 + 200);
                assert!(
                    w <= horizon,
                    "wait must stay within queue horizon {horizon:?}, got {w:?}"
                );
                assert!(
                    w >= Duration::from_millis(200),
                    "deep in backoff, at least the user cap, got {w:?}"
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

    /// Waits charged to 13 failures for `user`, each from a fresh
    /// source IP, all claimed at one injected instant (permits
    /// completed immediately so only counters / GCRA debt carry).
    fn rotating_ip_waits(cfg: ThrottleConfig, user: &str) -> Vec<Duration> {
        let t = AuthThrottle::new(cfg);
        let now = Instant::now();
        (0..13)
            .map(|i| {
                let ip: IpAddr = format!("198.51.102.{}", i + 1).parse().unwrap();
                match t.claim_failure_at(ip, user, now) {
                    FailureDecision::Delayed(w, p) => {
                        p.complete();
                        w
                    }
                    FailureDecision::TooMany => panic!("completed permits must not refuse"),
                }
            })
            .collect()
    }

    #[test]
    fn global_backoff_starts_after_threshold_across_ips() {
        // Round 5 (F1): spreading one username's guesses over
        // fresh IPs must not reset the allowance. With the test
        // knobs the global layer alone charges: free for the
        // first global_threshold (10) failures, then 100 ms,
        // 200 ms, capped at user_max_delay (200 ms).
        let waits = rotating_ip_waits(test_cfg(), "alice");
        assert!(
            waits[..10].iter().all(|w| *w == Duration::ZERO),
            "first 10 global failures free: {waits:?}"
        );
        assert_eq!(waits[10], Duration::from_millis(100), "{waits:?}");
        assert_eq!(waits[11], Duration::from_millis(200), "{waits:?}");
        assert_eq!(waits[12], Duration::from_millis(200), "{waits:?}");
        // No enumeration oracle: a username that does not exist
        // accumulates exactly the same global shape, because the
        // key is the presented string, not account existence.
        let ghost = rotating_ip_waits(test_cfg(), "no-such-user-xyz");
        assert_eq!(waits, ghost, "known vs unknown presented user");
    }

    #[test]
    fn global_rate_spaces_burst_and_queue_cap_refuses() {
        // Isolate the GCRA rate layer (base 0 removes the
        // exponential components): after the burst allowance of
        // 10, failure responses are spaced 1/20 s = 50 ms apart,
        // and beyond 8 sleeping failures for the username the
        // next failure is refused immediately (53300) until a
        // slot frees. Correct logins never claim, so they are
        // unaffected by the full queue by construction.
        let mut cfg = test_cfg();
        cfg.base_delay = Duration::ZERO;
        cfg.global_max_outstanding = 8;
        let t = AuthThrottle::new(cfg);
        let now = Instant::now();
        let mut held: Vec<FailurePermit> = Vec::new();
        for i in 0..10 {
            let ip: IpAddr = format!("198.51.103.{}", i + 1).parse().unwrap();
            match t.claim_failure_at(ip, "victim", now) {
                FailureDecision::Delayed(w, p) => {
                    assert_eq!(w, Duration::ZERO, "burst allowance claim {i}");
                    p.complete();
                }
                FailureDecision::TooMany => panic!("burst allowance must not refuse"),
            }
        }
        for i in 0..8 {
            let ip: IpAddr = format!("198.51.104.{}", i + 1).parse().unwrap();
            match t.claim_failure_at(ip, "victim", now) {
                FailureDecision::Delayed(w, p) => {
                    assert_eq!(
                        w,
                        Duration::from_millis(50 * (i as u64 + 1)),
                        "rate-spaced claim {i}"
                    );
                    held.push(p);
                }
                FailureDecision::TooMany => panic!("within queue cap must delay"),
            }
        }
        assert_eq!(t.outstanding_for_user("victim"), 8);
        let refused_ip: IpAddr = "198.51.104.99".parse().unwrap();
        assert!(
            matches!(
                t.claim_failure_at(refused_ip, "victim", now),
                FailureDecision::TooMany
            ),
            "full global queue must refuse"
        );
        held.pop().expect("held permit").complete();
        assert_eq!(t.outstanding_for_user("victim"), 7);
        let ip: IpAddr = "198.51.104.100".parse().unwrap();
        match t.claim_failure_at(ip, "victim", now) {
            FailureDecision::Delayed(w, p) => {
                assert_eq!(w, Duration::from_millis(450), "spacing continues");
                p.complete();
            }
            FailureDecision::TooMany => panic!("freed slot must be claimable"),
        }
        drop(held);
    }

    #[test]
    fn global_counter_decays_after_idle_window() {
        let mut cfg = test_cfg();
        cfg.global_window = Duration::from_secs(10);
        let t = AuthThrottle::new(cfg);
        let now = Instant::now();
        for i in 0..11 {
            let ip: IpAddr = format!("198.51.105.{}", i + 1).parse().unwrap();
            match t.claim_failure_at(ip, "alice", now) {
                FailureDecision::Delayed(_, p) => p.complete(),
                FailureDecision::TooMany => panic!("must not refuse"),
            }
        }
        assert!(
            t.delay_for_at(addr("198.51.105.50"), "alice", now) > Duration::ZERO,
            "deep in global backoff at claim time"
        );
        let later = now.checked_add(Duration::from_secs(10)).unwrap();
        assert_eq!(
            t.delay_for_at(addr("198.51.105.51"), "alice", later),
            Duration::ZERO,
            "idle window decay clears the peeked delay"
        );
        match t.claim_failure_at(addr("198.51.105.52"), "alice", later) {
            FailureDecision::Delayed(w, p) => {
                assert_eq!(w, Duration::ZERO, "counter reset after idle window");
                p.complete();
            }
            FailureDecision::TooMany => panic!("decayed counter must not refuse"),
        }
    }

    #[test]
    fn success_by_other_user_does_not_reset_victim_ip_or_global() {
        // F3: one valid low-privilege account on the same IP must
        // not zero the backoff against another account.
        let t = AuthThrottle::new(test_cfg());
        let ip = addr("198.51.100.60");
        for _ in 0..12 {
            t.record_failure(ip, "victim");
        }
        t.record_success(ip, "esuyo");
        // A third user from the same IP still pays the (halved)
        // IP component: fails 12 -> 6, backoff(6) at base 100 ms
        // is 200 ms. Zeroing would give ZERO here.
        assert_eq!(
            t.delay_for(ip, "carol"),
            Duration::from_millis(200),
            "IP counter halved, not zeroed, by another user's success"
        );
        assert!(
            t.delay_for(ip, "victim") >= Duration::from_millis(200),
            "victim pair/global components untouched by esuyo's success"
        );

        // The victim's own success halves - does not zero - the
        // global counter: 40 failures -> 20, still deep in the
        // global backoff for a fresh IP.
        let t2 = AuthThrottle::new(test_cfg());
        let now = Instant::now();
        for i in 0..40 {
            let src: IpAddr = format!("198.51.106.{}", i + 1).parse().unwrap();
            t2.record_failure_at(src, "victim", now);
        }
        t2.record_success_at(addr("203.0.113.9"), "victim", now);
        assert!(
            t2.delay_for_at(addr("198.51.106.99"), "victim", now) >= Duration::from_millis(200),
            "own success halves (40 -> 20) but does not zero the global counter"
        );
    }

    #[test]
    fn hard_caps_bound_all_maps_and_evict_oldest_idle() {
        // F2: TTL alone is not a bound. With a tiny cap every map
        // stays <= cap under a flood of distinct keys, and the
        // oldest idle entries are the ones evicted.
        let mut cfg = test_cfg();
        cfg.max_tracked = 10;
        cfg.base_delay = Duration::ZERO;
        let t = AuthThrottle::new(cfg);
        let now = Instant::now();
        for i in 0..25u8 {
            let ip: IpAddr = format!("127.10.0.{i}").parse().unwrap();
            let at = now
                .checked_add(Duration::from_millis(u64::from(i) * 10))
                .unwrap();
            t.record_failure_at(ip, &format!("user{i}"), at);
            let (by_ip, by_pair, by_user) = t.tracked_entries();
            assert!(
                by_ip <= 10 && by_pair <= 10 && by_user <= 10,
                "caps exceeded at i={i}: by_ip={by_ip} by_pair={by_pair} by_user={by_user}"
            );
        }
        let st = t.inner.state.lock().unwrap();
        assert!(!st.by_user.contains_key("user0"), "oldest idle evicted");
        assert!(st.by_user.contains_key("user24"), "newest retained");
        assert!(!st
            .by_pair
            .contains_key(&(addr("127.10.0.0"), "user0".to_string())));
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
