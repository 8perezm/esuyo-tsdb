//! Authentication attempt throttling (review-wirefuzz M-4, redesigned
//! in rounds 4-6 - see `docs/design/AUTH-THROTTLE.md`).
//!
//! Every password-bearing door (PostgreSQL wire, gateway, replication
//! handshake) shares this tracker. The invariant is: **only a verified
//! failure pays a delay**. Callers check credentials first; a correct
//! login never calls [`AuthThrottle::claim_failure`] and never waits,
//! regardless of how many wrong attempts are queued for its IP or
//! username.
//!
//! A verified failure calls [`AuthThrottle::claim_failure`] (or the
//! scoped replication variant, keyed by source address rather than the
//! unauthenticated `node_id`), which atomically claims:
//!
//! * Per-IP exponential backoff: free up to `threshold` (default 5),
//!   then `base` (1 s) doubling to `max_delay` (30 s).
//! * Per-`(IP, username)` exponential backoff capped at
//!   `user_max_delay` (2 s).
//! * Global per-presented-username layer (round 5): a failure counter
//!   across all source IPs (idle-decays after `global_window`, 10 min),
//!   exponential backoff after `global_threshold` (default 10), and a
//!   GCRA failure-**answer** rate of `global_rate_per_sec` (default
//!   20/s) with a burst allowance of `global_threshold`. Slot times
//!   incorporate the backoff floor, so parked answers stay spaced
//!   `1/rate` apart even when the backoff exceeds one interval.
//!   Registered only after a verified failure, for the presented
//!   username whether or not it exists (no enumeration oracle).
//!
//! Round 6 parked-socket design (review-wirefuzz6):
//!
//! * A delayed failure releases the connection's `max_connections`
//!   permit **before** sleeping (see callers), so parked sockets do not
//!   consume normal session capacity and correct logins stay fast.
//! * Parked sockets are bounded separately: per IP
//!   [`ThrottleConfig::parked_per_ip`] (default 64), per username
//!   [`ThrottleConfig::parked_per_user`] (default 600 = 20/s x 30 s),
//!   global total [`ThrottleConfig::parked_total`] (default 4096).
//!   Every wait is clamped to [`ThrottleConfig::park_horizon`]
//!   (default 30 s).
//! * **No immediate refusal leak**: when a parked budget is full, the
//!   failure is NOT answered immediately (an immediate 53300 after the
//!   credential check would tell the attacker the guess was wrong).
//!   Instead [`FailureDecision::DropAfter`] holds the socket for the
//!   horizon and closes it without sending any answer. The accept
//!   loops still bound total accepted sockets (`max_connections + 3 x
//!   parked_total + 1024`) and raise the soft `RLIMIT_NOFILE` to
//!   131072 when possible.
//! * Success semantics: `record_success` removes the pair counter and
//!   **halves, rounding up** (never zeroes) the per-IP counter and the
//!   global counter / GCRA debt toward now.
//! * Each map (`by_ip`, `by_pair`, `by_user`) is hard-capped at
//!   `max_tracked` (default 50,000) entries; insertion at the cap
//!   evicts the oldest idle batch down to 90%. The 1 h TTL prune stays.
//! * A successful login leaves already-parked failures in flight; their
//!   permits release their outstanding slot when answered or dropped.
//!
//! Environment knobs (all parsed with hard bounds; an out-of-range or
//! malformed value is logged and ignored, keeping the default):
//! `ESUYO_AUTH_THROTTLE=off`, `ESUYO_AUTH_THROTTLE_THRESHOLD`,
//! `ESUYO_AUTH_THROTTLE_BASE_MS`, `ESUYO_AUTH_THROTTLE_MAX_MS`,
//! `ESUYO_AUTH_THROTTLE_USER_MAX_MS`,
//! `ESUYO_AUTH_THROTTLE_PARKED_PER_IP`,
//! `ESUYO_AUTH_THROTTLE_PARKED_PER_USER`,
//! `ESUYO_AUTH_THROTTLE_PARKED_TOTAL`,
//! `ESUYO_AUTH_THROTTLE_PARK_HORIZON_MS`,
//! `ESUYO_AUTH_THROTTLE_GLOBAL_THRESHOLD`,
//! `ESUYO_AUTH_THROTTLE_GLOBAL_WINDOW_SECS`,
//! `ESUYO_AUTH_THROTTLE_GLOBAL_RATE_PER_SEC` (0 disables only the
//! rate layer) and `ESUYO_AUTH_THROTTLE_MAX_TRACKED`.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Hard cap applied to each tracking map when a config carries 0.
pub const DEFAULT_MAX_TRACKED: usize = 50_000;

/// Raise the soft open-file limit toward the hard limit so the
/// parked-connection budget (default 4096 sockets, plus overflow
/// holds) does not hit a low shell default (the benchmark laptop's
/// soft limit is 1024). Runs once per process; failure is only
/// logged (the accept ceiling still bounds sockets).
fn raise_nofile_limit() {
    #[cfg(unix)]
    {
        use std::sync::Once;
        static ONCE: Once = Once::new();
        ONCE.call_once(|| unsafe {
            let mut lim = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            if libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) == 0 {
                let wanted = lim.rlim_max.min(131_072);
                if lim.rlim_cur < wanted {
                    lim.rlim_cur = wanted;
                    if libc::setrlimit(libc::RLIMIT_NOFILE, &lim) != 0 {
                        eprintln!(
                            "[auth-throttle] setrlimit(RLIMIT_NOFILE, {wanted}) failed; \
                                 keeping current limit"
                        );
                    }
                }
            }
        });
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ThrottleConfig {
    pub enabled: bool,
    pub threshold: u32,
    pub base_delay: Duration,
    pub max_delay: Duration,
    pub user_max_delay: Duration,
    /// Maximum parked (delayed) failures allowed at once per source
    /// IP (default 64). Beyond that, a verified failure is held on its
    /// socket until the horizon and then closed without an answer
    /// (round 6: never an immediate refusal, which would leak the
    /// guess result).
    pub parked_per_ip: u32,
    /// Global per-username layer (round 5, F1): failures across all
    /// source IPs for one presented username. The backoff starts
    /// after this many failures (default 10) and this many failures
    /// are answered immediately (free allowance / GCRA burst).
    pub global_threshold: u32,
    /// Idle decay for the global counter: with no failure for this
    /// username for this long (default 10 min) the counter and its
    /// GCRA debt reset on the next failure.
    pub global_window: Duration,
    /// Global failure-response rate per username (default 20/s);
    /// 0 disables only this rate layer (the exponential backoff
    /// still applies). Slots are spaced `1/rate` apart.
    pub global_rate_per_sec: u32,
    /// Maximum parked failures for one username across all source
    /// IPs (default 600 = rate 20/s x horizon 30 s).
    pub parked_per_user: u32,
    /// Global parked-connection budget across all usernames/IPs
    /// (default 4096). Beyond it verified failures are held until
    /// the horizon and then closed without an answer.
    pub parked_total: u32,
    /// Maximum time a verified failure may be parked before its
    /// answer (default 30 s). Attempts whose GCRA slot would land
    /// beyond this are answered at the horizon, never earlier.
    pub park_horizon: Duration,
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
            parked_per_ip: 64,
            global_threshold: 10,
            global_window: Duration::from_secs(600),
            global_rate_per_sec: 20,
            parked_per_user: 600,
            parked_total: 4096,
            park_horizon: Duration::from_secs(30),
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

/// Parse one env value with hard bounds, logging and returning `None`
/// (keep default) for malformed/absurd input - never cast a u64
/// through a narrowing cast without checking it first.
fn parse_bounded_env_value(name: &str, raw: &str, lo: u64, hi: u64) -> Option<u64> {
    match raw.trim().parse::<u64>() {
        Ok(n) if (lo..=hi).contains(&n) => Some(n),
        Ok(n) => {
            eprintln!("[auth-throttle] ignoring {name}={n}: outside [{lo}, {hi}], using default");
            None
        }
        Err(_) => {
            eprintln!("[auth-throttle] ignoring malformed {name}: using default");
            None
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
    // Round 6 (LOW): never truncate a u64 through a cast. Every knob
    // is bounded before conversion; an absurd (out-of-range or
    // unparsable) value is rejected with a log line and the compiled
    // default is kept.
    let parse_bounded = |name: &str, lo: u64, hi: u64| -> Option<u64> {
        let raw = std::env::var(name).ok()?;
        parse_bounded_env_value(name, &raw, lo, hi)
    };
    const MAX_MS: u64 = 24 * 60 * 60 * 1000;
    const MAX_COUNT: u64 = 1_000_000;
    if let Some(n) = parse_bounded("ESUYO_AUTH_THROTTLE_THRESHOLD", 1, MAX_COUNT) {
        cfg.threshold = n as u32;
    }
    if let Some(n) = parse_bounded("ESUYO_AUTH_THROTTLE_BASE_MS", 0, MAX_MS) {
        cfg.base_delay = Duration::from_millis(n);
    }
    if let Some(n) = parse_bounded("ESUYO_AUTH_THROTTLE_MAX_MS", 0, MAX_MS) {
        cfg.max_delay = Duration::from_millis(n);
    }
    if let Some(n) = parse_bounded("ESUYO_AUTH_THROTTLE_USER_MAX_MS", 0, MAX_MS) {
        cfg.user_max_delay = Duration::from_millis(n);
    }
    if let Some(n) = parse_bounded("ESUYO_AUTH_THROTTLE_PARKED_PER_IP", 1, MAX_COUNT) {
        cfg.parked_per_ip = n as u32;
    }
    if let Some(n) = parse_bounded("ESUYO_AUTH_THROTTLE_PARKED_PER_USER", 1, MAX_COUNT) {
        cfg.parked_per_user = n as u32;
    }
    if let Some(n) = parse_bounded("ESUYO_AUTH_THROTTLE_PARKED_TOTAL", 1, MAX_COUNT) {
        cfg.parked_total = n as u32;
    }
    if let Some(n) = parse_bounded("ESUYO_AUTH_THROTTLE_PARK_HORIZON_MS", 1, MAX_MS) {
        cfg.park_horizon = Duration::from_millis(n);
    }
    if let Some(n) = parse_bounded("ESUYO_AUTH_THROTTLE_GLOBAL_THRESHOLD", 1, MAX_COUNT) {
        cfg.global_threshold = n as u32;
    }
    if let Some(n) = parse_bounded(
        "ESUYO_AUTH_THROTTLE_GLOBAL_WINDOW_SECS",
        1,
        365 * 24 * 60 * 60,
    ) {
        cfg.global_window = Duration::from_secs(n);
    }
    if let Some(n) = parse_bounded("ESUYO_AUTH_THROTTLE_GLOBAL_RATE_PER_SEC", 0, MAX_COUNT) {
        cfg.global_rate_per_sec = n as u32;
    }
    if let Some(n) = parse_bounded("ESUYO_AUTH_THROTTLE_MAX_TRACKED", 1, 10_000_000) {
        cfg.max_tracked = n as usize;
    }
    cfg
}

/// Legacy too-many-attempts message (rounds 3-5 immediate refusal).
/// Round 6 never returns an immediate refusal after a verified failure
/// (`DropAfter` closes silently at the horizon instead); kept only so
/// external callers/tests importing the constant still compile.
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
    /// Parked failures for this global key, across all source IPs.
    outstanding: u32,
    last_seen: Instant,
    /// Round 6 GCRA slot time: time of the last scheduled parked
    /// failure answer. The next parked failure is answered one
    /// interval later (clamped to the horizon).
    next_slot: Instant,
}

impl GlobalFailState {
    fn fresh(now: Instant) -> Self {
        GlobalFailState {
            fails: 0,
            outstanding: 0,
            last_seen: now,
            next_slot: now,
        }
    }
}

#[derive(Default)]
struct ThrottleState {
    by_ip: HashMap<IpAddr, FailState>,
    /// Per-(IP, presented-name) state.
    by_pair: HashMap<(IpAddr, String), FailState>,
    /// Global per-username (or replication-source) state: failure-only
    /// backoff and GCRA rate limiting across all source addresses.
    by_user: HashMap<String, GlobalFailState>,
    /// Total parked failures currently held across all keys.
    parked_total: u32,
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
    /// Global key (username or replication source) charged for this
    /// permit, if any.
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
            st.parked_total = st.parked_total.saturating_sub(1);
            if let Some(s) = st.by_ip.get_mut(&ip) {
                s.outstanding = s.outstanding.saturating_sub(1);
                if s.outstanding == 0 && s.fails == 0 {
                    st.by_ip.remove(&ip);
                }
            }
            if let Some(user) = user {
                if let Some(s) = st.by_user.get_mut(user) {
                    s.outstanding = s.outstanding.saturating_sub(1);
                    if s.outstanding == 0 && s.fails == 0 {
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
    /// Park for the duration (holding the permit) with NO connection
    /// permit/thread, then send the ordinary authentication-failure
    /// response. Never faster than the per-username GCRA slot time.
    Delayed(Duration, FailurePermit),
    /// A parked budget (per-IP, per-username or global total) is
    /// full. Hold the socket for the duration, then close it WITHOUT
    /// sending any answer: an immediate refusal would tell the
    /// attacker the guess was wrong. The connection permit is
    /// released before waiting.
    DropAfter(Duration),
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
        raise_nofile_limit();
        AuthThrottle::new(config_from_env())
    }

    pub fn enabled(&self) -> bool {
        self.inner.cfg.enabled
    }

    /// Global parked-connection budget (used by the accept loops to
    /// size their total accepted-socket ceiling).
    pub fn parked_total_limit(&self) -> u32 {
        self.inner.cfg.parked_total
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
            s.next_slot = now;
        }
    }

    /// Peek the GCRA answer time for the next failure of a global
    /// entry (without advancing): free up to the burst allowance,
    /// otherwise one interval after the last scheduled slot, clamped
    /// to the horizon.
    fn global_slot_peek(
        s: &GlobalFailState,
        now: Instant,
        next_fails: u32,
        cfg: &ThrottleConfig,
    ) -> Duration {
        if next_fails <= cfg.global_threshold {
            return Duration::ZERO;
        }
        let Some(interval) = cfg.global_interval() else {
            return Duration::ZERO;
        };
        let prev = if s.next_slot > now { s.next_slot } else { now };
        let answer = prev.checked_add(interval).unwrap_or(prev);
        let horizon = now.checked_add(cfg.park_horizon).unwrap_or(now);
        answer.min(horizon).saturating_duration_since(now)
    }

    /// Peek: the delay a failing attempt from `ip` as `user` would
    /// be charged if it failed right now (max of the per-IP,
    /// per-(IP, username) and global backoffs / GCRA slot for the
    /// next failure). Does not claim a slot and never accounts a
    /// correct login - correct attempts do not call this at all.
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
                    let fails_next = s.fails.saturating_add(1);
                    let backoff = Self::failure_backoff(
                        fails_next,
                        cfg.global_threshold,
                        cfg.base_delay,
                        cfg.user_max_delay,
                    );
                    let slot = Self::global_slot_peek(s, now, fails_next, cfg);
                    wait = wait.max(backoff).max(slot);
                }
            }
        }
        wait.min(cfg.park_horizon)
    }

    /// Claim the failure slot for an attempt whose credentials have
    /// already been verified and found wrong. This is the ONLY
    /// entry point that charges a delay, and it must be called
    /// after the credential check fails - never before it - so a
    /// correct password always takes the fast path.
    pub fn claim_failure(&self, ip: IpAddr, user: &str) -> FailureDecision {
        self.claim_failure_at(ip, user, Instant::now())
    }

    /// Scoped claim used by the replication door: delays/queues are
    /// keyed by the source address (`global_key`), with the
    /// unauthenticated `node_id` only an additional pair dimension -
    /// never the sole key (round 6 MEDIUM fix).
    pub fn claim_failure_scoped(
        &self,
        ip: IpAddr,
        pair_user: &str,
        global_key: &str,
    ) -> FailureDecision {
        self.claim_failure_scoped_at(ip, pair_user, global_key, Instant::now())
    }

    fn claim_failure_at(&self, ip: IpAddr, user: &str, now: Instant) -> FailureDecision {
        self.claim_failure_scoped_at(ip, user, user, now)
    }

    fn claim_failure_scoped_at(
        &self,
        ip: IpAddr,
        pair_user: &str,
        global_key: &str,
        now: Instant,
    ) -> FailureDecision {
        let cfg = &self.inner.cfg;
        if !cfg.enabled {
            return FailureDecision::Delayed(Duration::ZERO, FailurePermit::disarmed());
        }
        let Ok(mut st) = self.inner.state.lock() else {
            return FailureDecision::Delayed(Duration::ZERO, FailurePermit::disarmed());
        };
        self.prune_locked(&mut st, now);
        self.enforce_caps_locked(&mut st, ip, pair_user, now);
        let ip_state = st.by_ip.entry(ip).or_insert_with(|| FailState::fresh(now));
        ip_state.fails = ip_state.fails.saturating_add(1);
        ip_state.last_seen = now;
        let ip_wait =
            Self::failure_backoff(ip_state.fails, cfg.threshold, cfg.base_delay, cfg.max_delay);
        let mut wait = ip_wait;
        let mut global_tracked = false;
        if !pair_user.is_empty() {
            let pair = st
                .by_pair
                .entry((ip, pair_user.to_string()))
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
        if !global_key.is_empty() {
            let gs = st
                .by_user
                .entry(global_key.to_string())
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
            wait = wait.max(global_backoff);
            if let Some(interval) = cfg.global_interval() {
                if gs.fails > cfg.global_threshold {
                    // Round 6: schedule the answer after BOTH the
                    // earliest backoff floor and the previous GCRA
                    // slot. Basing the slot on `now` alone let
                    // concurrent claims with a backoff longer than
                    // one interval (e.g. the 2 s global cap) bunch
                    // up and all answer together at 2 s, defeating
                    // the per-username answer-rate bound.
                    let horizon = now.checked_add(cfg.park_horizon).unwrap_or(now);
                    let earliest = now.checked_add(wait).unwrap_or(horizon);
                    let prev = if gs.next_slot > now {
                        gs.next_slot
                    } else {
                        now
                    };
                    let after_slot = prev.checked_add(interval).unwrap_or(prev);
                    let answer = earliest.max(after_slot).min(horizon);
                    gs.next_slot = answer;
                    wait = answer.saturating_duration_since(now);
                }
            }
        }
        // The horizon bounds every parked wait (socket hold time).
        let wait = wait.min(cfg.park_horizon);
        if wait.is_zero() {
            return FailureDecision::Delayed(wait, FailurePermit::disarmed());
        }
        // Parked budget: never an immediate refusal (that would leak
        // the guess result). When any budget is full the socket is
        // held for the horizon and then closed with no answer.
        let ip_parked = st.by_ip.get(&ip).map_or(0, |s| s.outstanding);
        let user_parked = if global_key.is_empty() {
            0
        } else {
            st.by_user.get(global_key).map_or(0, |s| s.outstanding)
        };
        if st.parked_total >= cfg.parked_total
            || ip_parked >= cfg.parked_per_ip
            || (!global_key.is_empty() && user_parked >= cfg.parked_per_user)
        {
            return FailureDecision::DropAfter(cfg.park_horizon);
        }
        if let Some(s) = st.by_ip.get_mut(&ip) {
            s.outstanding = s.outstanding.saturating_add(1);
        }
        if global_tracked {
            if let Some(s) = st.by_user.get_mut(global_key) {
                s.outstanding = s.outstanding.saturating_add(1);
            }
        }
        st.parked_total = st.parked_total.saturating_add(1);
        FailureDecision::Delayed(
            wait,
            FailurePermit {
                inner: Some(Arc::clone(&self.inner)),
                ip,
                user: if global_tracked && !global_key.is_empty() {
                    Some(global_key.to_string())
                } else {
                    None
                },
            },
        )
    }

    /// Record a failed attempt from `ip` as `user` (legacy
    /// counting API, kept for callers/tests that count without
    /// delaying the response). Prefer [`Self::claim_failure`] at
    /// the three authentication doors, which also returns the
    /// delay and enforces the parked budget.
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
                let gs = st
                    .by_user
                    .entry(user.to_string())
                    .or_insert_with(|| GlobalFailState::fresh(now));
                Self::decay_global(gs, now, cfg);
                gs.fails = gs.fails.saturating_add(1);
                gs.last_seen = now;
                if let Some(interval) = cfg.global_interval() {
                    if gs.fails > cfg.global_threshold {
                        let prev = if gs.next_slot > now {
                            gs.next_slot
                        } else {
                            now
                        };
                        let start = prev.checked_add(interval).unwrap_or(prev);
                        let horizon = now.checked_add(cfg.park_horizon).unwrap_or(now);
                        gs.next_slot = start.min(horizon);
                    }
                }
            }
        }
    }

    /// A successful login: removes only the `(ip, user)` pair
    /// counter, **halves** (rounding up, so one failure does not
    /// become zero) the per-IP counter, and halves - does not zero -
    /// that username's global counter and GCRA debt. A correct login
    /// itself never waits on any of this.
    pub fn record_success(&self, ip: IpAddr, user: &str) {
        self.record_success_at(ip, user, Instant::now());
    }

    /// Scoped success counterpart for [`Self::claim_failure_scoped`].
    pub fn record_success_scoped(&self, ip: IpAddr, pair_user: &str, global_key: &str) {
        self.record_success_scoped_at(ip, pair_user, global_key, Instant::now());
    }

    fn record_success_at(&self, ip: IpAddr, user: &str, now: Instant) {
        self.record_success_scoped_at(ip, user, user, now);
    }

    fn record_success_scoped_at(
        &self,
        ip: IpAddr,
        pair_user: &str,
        global_key: &str,
        now: Instant,
    ) {
        if let Ok(mut st) = self.inner.state.lock() {
            if let Some(s) = st.by_ip.get_mut(&ip) {
                s.fails = s.fails.div_ceil(2);
                s.last_seen = now;
                if s.fails == 0 && s.outstanding == 0 {
                    st.by_ip.remove(&ip);
                }
            }
            if !pair_user.is_empty() {
                st.by_pair.remove(&(ip, pair_user.to_string()));
            }
            if !global_key.is_empty() {
                let cfg = &self.inner.cfg;
                let mut remove_user = false;
                if let Some(s) = st.by_user.get_mut(global_key) {
                    Self::decay_global(s, now, cfg);
                    s.fails = s.fails.div_ceil(2);
                    s.last_seen = now;
                    if s.next_slot > now {
                        let debt = s.next_slot.saturating_duration_since(now);
                        let ns = debt.as_nanos();
                        let half_ns = ns.div_ceil(2).min(u64::MAX as u128) as u64;
                        s.next_slot = now
                            .checked_add(Duration::from_nanos(half_ns))
                            .unwrap_or(now);
                    }
                    remove_user = s.fails == 0 && s.outstanding == 0;
                }
                if remove_user {
                    st.by_user.remove(global_key);
                }
            }
        }
    }

    /// Total parked failures currently held across all keys.
    pub fn parked_total(&self) -> u32 {
        self.inner
            .state
            .lock()
            .map(|st| st.parked_total)
            .unwrap_or(0)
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
            parked_per_ip: 64,
            global_threshold: 10,
            global_window: Duration::from_secs(600),
            global_rate_per_sec: 20,
            parked_per_user: 600,
            parked_total: 4096,
            park_horizon: Duration::from_secs(30),
            max_tracked: DEFAULT_MAX_TRACKED,
        }
    }

    fn addr(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    fn delayed(d: FailureDecision) -> (Duration, FailurePermit) {
        match d {
            FailureDecision::Delayed(w, p) => (w, p),
            FailureDecision::DropAfter(w) => panic!("expected Delayed, got DropAfter({w:?})"),
        }
    }

    fn drop_after(d: FailureDecision) -> Duration {
        match d {
            FailureDecision::DropAfter(w) => w,
            FailureDecision::Delayed(w, _) => panic!("expected DropAfter, got Delayed({w:?})"),
        }
    }

    #[test]
    fn gcra_slots_space_answers_and_clamp_to_horizon() {
        let mut cfg = test_cfg();
        cfg.base_delay = Duration::ZERO;
        cfg.max_delay = Duration::ZERO;
        cfg.user_max_delay = Duration::ZERO;
        cfg.global_threshold = 2;
        cfg.global_rate_per_sec = 20; // 50 ms slots
        cfg.park_horizon = Duration::from_millis(200);
        let t = AuthThrottle::new(cfg);
        let now = Instant::now();
        // Free allowance: first `global_threshold` failures answer now.
        for i in 0..2 {
            let ip: IpAddr = format!("198.51.100.{}", i + 1).parse().unwrap();
            let (w, p) = delayed(t.claim_failure_at(ip, "victim", now));
            assert_eq!(w, Duration::ZERO, "free allowance {i}");
            p.complete();
        }
        // Parked failures: n*50ms, clamped at the 200ms horizon.
        let expected = [50u64, 100, 150, 200, 200, 200];
        for (i, want) in expected.iter().enumerate() {
            let ip: IpAddr = format!("198.51.101.{}", i + 1).parse().unwrap();
            let (w, p) = delayed(t.claim_failure_at(ip, "victim", now));
            assert_eq!(
                w,
                Duration::from_millis(*want),
                "parked slot {i} must be >= its slot, clamped to horizon"
            );
            p.complete();
        }
        assert_eq!(t.parked_total(), 0, "completed permits free the budget");
    }

    #[test]
    fn gcra_slots_stay_spaced_when_backoff_exceeds_interval() {
        // Round 6: a backoff floor longer than the GCRA interval must
        // not bunch concurrent answers at the cap. With base 1 s and
        // a 50 ms slot, the answers are 1.0 s, 2.0 s, 2.05 s, 2.10 s...
        let mut cfg = test_cfg();
        cfg.threshold = 1;
        cfg.base_delay = Duration::from_millis(1000);
        cfg.max_delay = Duration::from_secs(30);
        cfg.user_max_delay = Duration::from_millis(2000);
        cfg.global_threshold = 1;
        cfg.global_rate_per_sec = 20;
        cfg.park_horizon = Duration::from_secs(10);
        let t = AuthThrottle::new(cfg);
        let now = Instant::now();
        let (w, p) = delayed(t.claim_failure_at(addr("198.51.104.1"), "victim", now));
        assert_eq!(w, Duration::ZERO, "single free allowance");
        p.complete();
        let mut waits = Vec::new();
        let mut held = Vec::new();
        for i in 0..5 {
            let ip: IpAddr = format!("198.51.104.{}", i + 10).parse().unwrap();
            let (w, p) = delayed(t.claim_failure_at(ip, "victim", now));
            waits.push(w);
            held.push(p);
        }
        assert_eq!(
            waits,
            vec![
                Duration::from_millis(1000),
                Duration::from_millis(2000),
                Duration::from_millis(2050),
                Duration::from_millis(2100),
                Duration::from_millis(2150),
            ],
            "backoff floor plus GCRA slot spacing must stay monotonic"
        );
        drop(held);
        assert_eq!(t.parked_total(), 0);
    }

    #[test]
    fn budget_full_never_answers_immediately() {
        let mut cfg = test_cfg();
        cfg.base_delay = Duration::ZERO;
        cfg.max_delay = Duration::ZERO;
        cfg.user_max_delay = Duration::ZERO;
        cfg.global_threshold = 1;
        cfg.global_rate_per_sec = 20;
        cfg.parked_per_user = 3;
        cfg.parked_per_ip = 2;
        cfg.parked_total = 10;
        cfg.park_horizon = Duration::from_secs(7);
        let t = AuthThrottle::new(cfg);
        let now = Instant::now();
        // The single free failure is answered immediately.
        let ip0 = addr("198.51.102.1");
        let (w, p) = delayed(t.claim_failure_at(ip0, "victim", now));
        assert_eq!(w, Duration::ZERO);
        p.complete();
        // Fill the per-user parked budget (3), holding the permits.
        let mut held = Vec::new();
        for i in 0..3 {
            let ip: IpAddr = format!("198.51.102.{}", i + 10).parse().unwrap();
            let (w, p) = delayed(t.claim_failure_at(ip, "victim", now));
            assert_eq!(w, Duration::from_millis(50 * (i as u64 + 1)));
            held.push(p);
        }
        assert_eq!(t.outstanding_for_user("victim"), 3);
        // Budget full: held until horizon then closed, never refused early.
        let ip: IpAddr = "198.51.102.99".parse().unwrap();
        assert_eq!(
            drop_after(t.claim_failure_at(ip, "victim", now)),
            Duration::from_secs(7)
        );
        // Per-IP budget (2): fill one IP with a fresh username.
        let ip2 = addr("198.51.102.50");
        let (w, p) = delayed(t.claim_failure_at(ip2, "other", now));
        assert_eq!(w, Duration::ZERO, "first failure free");
        p.complete();
        for i in 0..2 {
            let (w, p) = delayed(t.claim_failure_at(ip2, "other", now));
            assert_eq!(w, Duration::from_millis(50 * (i as u64 + 1)));
            held.push(p);
        }
        assert_eq!(t.outstanding_for(ip2), 2);
        assert_eq!(
            drop_after(t.claim_failure_at(ip2, "other", now)),
            Duration::from_secs(7)
        );
        // Releasing one permit makes the IP budget claimable again.
        held.pop().expect("held permit").complete();
        let (w, p) = delayed(t.claim_failure_at(ip2, "other", now));
        assert_eq!(w, Duration::from_millis(200));
        p.complete();
        drop(held);
        assert_eq!(t.parked_total(), 0);
    }

    #[test]
    fn global_parked_total_budget_drops_after_horizon() {
        let mut cfg = test_cfg();
        cfg.base_delay = Duration::ZERO;
        cfg.max_delay = Duration::ZERO;
        cfg.user_max_delay = Duration::ZERO;
        cfg.global_threshold = 1;
        cfg.global_rate_per_sec = 20;
        cfg.parked_per_user = 100;
        cfg.parked_per_ip = 100;
        cfg.parked_total = 2;
        cfg.park_horizon = Duration::from_secs(11);
        let t = AuthThrottle::new(cfg);
        let now = Instant::now();
        let mut held = Vec::new();
        for i in 0..2 {
            // Free failure then one parked failure per distinct user.
            let ip: IpAddr = format!("198.51.103.{}", i * 2 + 1).parse().unwrap();
            let (w, p) = delayed(t.claim_failure_at(ip, &format!("u{i}"), now));
            assert_eq!(w, Duration::ZERO);
            p.complete();
            let ip2: IpAddr = format!("198.51.103.{}", i * 2 + 2).parse().unwrap();
            let (w, p) = delayed(t.claim_failure_at(ip2, &format!("u{i}"), now));
            assert_eq!(w, Duration::from_millis(50));
            held.push(p);
        }
        assert_eq!(t.parked_total(), 2);
        let ip: IpAddr = "198.51.103.99".parse().unwrap();
        assert_eq!(
            drop_after(t.claim_failure_at(ip, "u0", now)),
            Duration::from_secs(11)
        );
        held.pop().expect("permit").complete();
        let (w, p) = delayed(t.claim_failure_at(ip, "u0", now));
        assert!(w > Duration::ZERO);
        p.complete();
        drop(held);
        assert_eq!(t.parked_total(), 0);
    }

    #[test]
    fn success_halves_with_rounding_up_not_truncation() {
        // Reviewer's interleaving: one wrong guess against a distinct
        // victim, then a valid login from the same IP. Truncating
        // 1/2 -> 0 erased the per-IP counter; rounding up keeps it 1.
        let mut cfg = test_cfg();
        cfg.threshold = 1;
        cfg.base_delay = Duration::from_millis(100);
        cfg.global_threshold = 100;
        cfg.global_rate_per_sec = 0;
        let t = AuthThrottle::new(cfg);
        let ip = addr("198.51.100.60");
        let now = Instant::now();
        for cycle in 0..10 {
            let victim = format!("victim{cycle}");
            let (w, p) = delayed(t.claim_failure_at(ip, &victim, now));
            p.complete();
            if cycle == 0 {
                assert_eq!(w, Duration::ZERO, "the very first failure is free");
            } else {
                assert_eq!(
                    w,
                    Duration::from_millis(100),
                    "the surviving 1 failure keeps the IP in backoff (cycle {cycle})"
                );
            }
            t.record_success_at(ip, "esuyo", now);
            let st = t.inner.state.lock().unwrap();
            let fails = st.by_ip.get(&ip).map_or(0, |s| s.fails);
            assert_eq!(
                fails, 1,
                "round-up halving must not zero 1 failure (cycle {cycle})"
            );
            drop(st);
            assert!(
                t.delay_for_at(ip, "carol", now) > Duration::ZERO,
                "IP backoff survives the valid login (cycle {cycle})"
            );
        }
        // Global counter: one failure then success keeps fails=1.
        let mut cfg2 = test_cfg();
        cfg2.threshold = 100;
        cfg2.base_delay = Duration::from_millis(100);
        cfg2.global_threshold = 1;
        cfg2.global_rate_per_sec = 0;
        let t2 = AuthThrottle::new(cfg2);
        let a = addr("198.51.100.61");
        t2.record_failure_at(a, "alice", now);
        t2.record_success_at(addr("198.51.100.62"), "alice", now);
        assert!(
            t2.delay_for_at(addr("198.51.100.63"), "alice", now) > Duration::ZERO,
            "global counter 1 -> 1, not 0"
        );
    }

    #[test]
    fn success_by_other_user_halves_but_does_not_zero_ip_or_global() {
        let t = AuthThrottle::new(test_cfg());
        let ip = addr("198.51.100.60");
        for _ in 0..12 {
            t.record_failure(ip, "victim");
        }
        t.record_success(ip, "esuyo");
        assert_eq!(
            t.delay_for(ip, "carol"),
            Duration::from_millis(200),
            "IP fails 12 -> 6, backoff(6) at base 100ms is 200ms"
        );
        assert!(t.delay_for(ip, "victim") >= Duration::from_millis(200));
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
    fn success_halves_gcra_debt_toward_now() {
        let mut cfg = test_cfg();
        cfg.base_delay = Duration::ZERO;
        cfg.max_delay = Duration::ZERO;
        cfg.user_max_delay = Duration::ZERO;
        cfg.global_threshold = 1;
        cfg.global_rate_per_sec = 20;
        let t = AuthThrottle::new(cfg);
        let now = Instant::now();
        let mut last = Duration::ZERO;
        for i in 0..5 {
            let ip: IpAddr = format!("198.51.100.{}", i + 1).parse().unwrap();
            let (w, p) = delayed(t.claim_failure_at(ip, "alice", now));
            last = w;
            p.complete();
        }
        // 5 claims with free=1: zero, then slots 50/100/150/200ms.
        assert_eq!(last, Duration::from_millis(200));
        t.record_success_at(addr("198.51.100.99"), "alice", now);
        let ip: IpAddr = "198.51.100.200".parse().unwrap();
        let (w, p) = delayed(t.claim_failure_at(ip, "alice", now));
        assert_eq!(
            w,
            Duration::from_millis(150),
            "200ms debt halves to 100, plus one 50ms slot = 150"
        );
        p.complete();
    }

    #[test]
    fn replication_scoped_key_is_source_address_not_node_id() {
        let mut cfg = test_cfg();
        cfg.base_delay = Duration::ZERO;
        cfg.max_delay = Duration::ZERO;
        cfg.user_max_delay = Duration::ZERO;
        cfg.global_threshold = 1;
        cfg.global_rate_per_sec = 20;
        cfg.park_horizon = Duration::from_secs(30);
        let t = AuthThrottle::new(cfg);
        let now = Instant::now();
        let ip = addr("198.51.107.1");
        let key = format!("repl-src:{ip}");
        let mut waits = Vec::new();
        for i in 0..4 {
            let node_id = format!("forge{i}");
            let (w, p) = delayed(t.claim_failure_scoped_at(ip, &node_id, &key, now));
            waits.push(w);
            p.complete();
        }
        assert_eq!(
            waits,
            vec![
                Duration::ZERO,
                Duration::from_millis(50),
                Duration::from_millis(100),
                Duration::from_millis(150)
            ],
            "rotating node_id must not reset the global per-source schedule"
        );
        // Fixed node id gives the identical schedule.
        let t2 = AuthThrottle::new(cfg);
        let mut fixed = Vec::new();
        for _ in 0..4 {
            let (w, p) = delayed(t2.claim_failure_scoped_at(ip, "fixed-node", &key, now));
            fixed.push(w);
            p.complete();
        }
        assert_eq!(waits, fixed);
        // Another source has its own schedule.
        let ip2 = addr("198.51.107.2");
        let (w, p) =
            delayed(t.claim_failure_scoped_at(ip2, "forge9", &format!("repl-src:{ip2}"), now));
        assert_eq!(w, Duration::ZERO);
        p.complete();
    }

    #[test]
    fn global_counter_decays_after_idle_window() {
        let mut cfg = test_cfg();
        cfg.base_delay = Duration::ZERO;
        cfg.global_threshold = 1;
        cfg.global_rate_per_sec = 20;
        cfg.global_window = Duration::from_secs(10);
        let t = AuthThrottle::new(cfg);
        let now = Instant::now();
        let mut last = Duration::ZERO;
        for i in 0..3 {
            let ip: IpAddr = format!("198.51.105.{}", i + 1).parse().unwrap();
            let (w, p) = delayed(t.claim_failure_at(ip, "alice", now));
            last = w;
            p.complete();
        }
        assert_eq!(last, Duration::from_millis(100));
        assert!(t.delay_for_at(addr("198.51.105.50"), "alice", now) > Duration::ZERO);
        let later = now.checked_add(Duration::from_secs(10)).unwrap();
        assert_eq!(
            t.delay_for_at(addr("198.51.105.51"), "alice", later),
            Duration::ZERO
        );
        let (w, p) = delayed(t.claim_failure_at(addr("198.51.105.52"), "alice", later));
        assert_eq!(
            w,
            Duration::ZERO,
            "counter and slot debt reset after idle window"
        );
        p.complete();
    }

    #[test]
    fn per_ip_and_pair_backoff_adds_never_under_slot() {
        let mut cfg = test_cfg();
        cfg.base_delay = Duration::from_millis(100);
        cfg.max_delay = Duration::from_millis(500);
        cfg.user_max_delay = Duration::from_millis(100);
        cfg.threshold = 5;
        cfg.global_threshold = 100;
        cfg.global_rate_per_sec = 0;
        let t = AuthThrottle::new(cfg);
        let ip = addr("198.51.100.20");
        let now = Instant::now();
        for _ in 0..5 {
            let (w, p) = delayed(t.claim_failure_at(ip, "alice", now));
            assert_eq!(w, Duration::ZERO);
            p.complete();
        }
        let (w, p) = delayed(t.claim_failure_at(ip, "alice", now));
        assert_eq!(
            w,
            Duration::from_millis(100),
            "6th failure pays base backoff"
        );
        p.complete();
        let (w, p) = delayed(t.claim_failure_at(ip, "alice", now));
        assert_eq!(w, Duration::from_millis(200), "7th doubles");
        p.complete();
        // Empty username still gets per-IP delay.
        let ip2 = addr("198.51.100.21");
        for _ in 0..6 {
            t.record_failure_at(ip2, "", now);
        }
        assert!(t.delay_for_at(ip2, "", now) > Duration::ZERO);
        let (w, p) = delayed(t.claim_failure_at(ip2, "", now));
        assert!(w > Duration::ZERO);
        p.complete();
    }

    #[test]
    fn hard_caps_bound_all_maps_and_evict_oldest_idle() {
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
        let (w, p) = delayed(t.claim_failure(ip, "carol"));
        assert_eq!(w, Duration::ZERO);
        p.complete();
    }

    #[test]
    fn env_values_are_bounded_before_cast() {
        // 2^32 must not truncate to 0 (round 6 LOW).
        assert_eq!(
            parse_bounded_env_value("X", "4294967296", 1, 1_000_000),
            None
        );
        assert_eq!(parse_bounded_env_value("X", "5", 1, 1_000_000), Some(5));
        assert_eq!(parse_bounded_env_value("X", "abc", 1, 100), None);
        assert_eq!(parse_bounded_env_value("X", "-5", 1, 100), None);
        assert_eq!(parse_bounded_env_value("X", "0", 1, 100), None);
        assert_eq!(
            parse_bounded_env_value("X", "18446744073709551615", 0, 1000),
            None
        );
    }
}
