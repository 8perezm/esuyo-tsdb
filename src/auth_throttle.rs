//! Authentication attempt throttling (review-wirefuzz M-4).
//!
//! Every password-bearing door (PostgreSQL wire, gateway, replication
//! handshake) shares this tracker: after
//! [`ThrottleConfig::threshold`] consecutive failures, further
//! attempts are delayed with exponential backoff (doubling, capped).
//!
//! Lockout safety: the *hard* delay is keyed on the source IP only,
//! so an attacker failing as the legitimate user from another IP
//! cannot lock that user out - their own address absorbs the delay.
//! The per-username delay is much softer (short cap) and exists only
//! to slow credential stuffing spread across many source IPs; it
//! never grows past [`ThrottleConfig::user_max_delay`]. A successful
//! login resets both counters.
//!
//! The tracker is pure bookkeeping plus `Instant` arithmetic; callers
//! `sleep` for the returned duration before processing an attempt.
//! Configuration comes from the environment (the same pattern as the
//! memory-limit knobs): `ESUYO_AUTH_THROTTLE=off` disables it,
//! `ESUYO_AUTH_THROTTLE_THRESHOLD`, `ESUYO_AUTH_THROTTLE_BASE_MS`,
//! `ESUYO_AUTH_THROTTLE_MAX_MS` and `ESUYO_AUTH_THROTTLE_USER_MAX_MS`
//! tune the shape. Defaults: threshold 5, base 1 s doubling to a
//! 30 s IP cap, 2 s username cap.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy)]
pub struct ThrottleConfig {
    pub enabled: bool,
    pub threshold: u32,
    pub base_delay: Duration,
    pub max_delay: Duration,
    pub user_max_delay: Duration,
}

impl Default for ThrottleConfig {
    fn default() -> Self {
        ThrottleConfig {
            enabled: true,
            threshold: 5,
            base_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(30),
            user_max_delay: Duration::from_secs(2),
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
    cfg
}

#[derive(Debug, Clone, Copy)]
struct FailState {
    fails: u32,
    next_allowed: Instant,
}

/// Per-server authentication throttle. Cheap to clone behind an
/// `Arc`; all state lives in one mutex-guarded map pair. Entries for
/// addresses/usernames that later succeed are removed; stale entries
/// are pruned opportunistically when the maps grow large.
pub struct AuthThrottle {
    cfg: ThrottleConfig,
    by_ip: Mutex<HashMap<IpAddr, FailState>>,
    by_user: Mutex<HashMap<String, FailState>>,
}

impl AuthThrottle {
    pub fn new(cfg: ThrottleConfig) -> Self {
        AuthThrottle {
            cfg,
            by_ip: Mutex::new(HashMap::new()),
            by_user: Mutex::new(HashMap::new()),
        }
    }

    pub fn from_env() -> Self {
        AuthThrottle::new(config_from_env())
    }

    pub fn enabled(&self) -> bool {
        self.cfg.enabled
    }

    /// Exponential backoff for the `fails`-th consecutive failure:
    /// zero below the threshold, then base, 2*base, 4*base, ...
    /// capped at `cap`.
    fn backoff(fails: u32, threshold: u32, base: Duration, cap: Duration) -> Duration {
        if fails < threshold {
            return Duration::ZERO;
        }
        let shift = (fails - threshold).min(16);
        let mult = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
        let scaled = base.checked_mul(mult as u32).unwrap_or(cap);
        scaled.min(cap)
    }

    /// How long the caller must wait before processing the next
    /// attempt from `ip` as `user` (the softer username delay can
    /// only shorten nothing: the wait is the max of the two).
    pub fn delay_for(&self, ip: IpAddr, user: &str) -> Duration {
        if !self.cfg.enabled {
            return Duration::ZERO;
        }
        let now = Instant::now();
        let mut wait = Duration::ZERO;
        if let Ok(map) = self.by_ip.lock() {
            if let Some(st) = map.get(&ip) {
                wait = wait.max(st.next_allowed.saturating_duration_since(now));
            }
        }
        if !user.is_empty() {
            if let Ok(map) = self.by_user.lock() {
                if let Some(st) = map.get(user) {
                    wait = wait.max(st.next_allowed.saturating_duration_since(now));
                }
            }
        }
        wait
    }

    /// Reserve this attempt at check time (M2-3): atomically claim
    /// the next slot for `ip` (and `user`, when non-empty), bump the
    /// failure counters for the reservation, and return how long
    /// the caller must sleep before processing the attempt.
    ///
    /// Reserving — rather than reading with [`Self::delay_for`] and
    /// counting only when the finished attempt fails — closes the
    /// parallel-burst race: N concurrent attempts that all check
    /// before any of them fails no longer share one short delay;
    /// each reservation pushes `next_allowed` out by the current
    /// backoff, so the N waits are staggered instead of overlapping.
    /// Callers must NOT also `record_failure` for a reserved attempt
    /// (it is already counted); `record_success` still resets.
    /// Sequential waits keep the doubling shape: attempt k+1 sleeps
    /// `backoff(k)`, exactly what the check-then-record flow
    /// produced after failure k landed.
    pub fn reserve_for(&self, ip: IpAddr, user: &str) -> Duration {
        if !self.cfg.enabled {
            return Duration::ZERO;
        }
        let now = Instant::now();
        self.prune(now);
        let mut wait = Duration::ZERO;
        if let Ok(mut map) = self.by_ip.lock() {
            let st = map.entry(ip).or_insert(FailState {
                fails: 0,
                next_allowed: now,
            });
            let slot = st.next_allowed.max(now);
            wait = wait.max(slot.saturating_duration_since(now));
            st.fails = st.fails.saturating_add(1);
            let d = Self::backoff(
                st.fails,
                self.cfg.threshold,
                self.cfg.base_delay,
                self.cfg.max_delay,
            );
            st.next_allowed = slot + d;
        }
        if !user.is_empty() {
            if let Ok(mut map) = self.by_user.lock() {
                let st = map.entry(user.to_string()).or_insert(FailState {
                    fails: 0,
                    next_allowed: now,
                });
                let slot = st.next_allowed.max(now);
                wait = wait.max(slot.saturating_duration_since(now));
                st.fails = st.fails.saturating_add(1);
                let d = Self::backoff(
                    st.fails,
                    self.cfg.threshold,
                    self.cfg.base_delay,
                    self.cfg.user_max_delay,
                );
                st.next_allowed = slot + d;
            }
        }
        wait
    }

    /// Record a failed attempt from `ip` as `user`.
    pub fn record_failure(&self, ip: IpAddr, user: &str) {
        if !self.cfg.enabled {
            return;
        }
        let now = Instant::now();
        self.prune(now);
        if let Ok(mut map) = self.by_ip.lock() {
            let st = map.entry(ip).or_insert(FailState {
                fails: 0,
                next_allowed: now,
            });
            st.fails = st.fails.saturating_add(1);
            let d = Self::backoff(
                st.fails,
                self.cfg.threshold,
                self.cfg.base_delay,
                self.cfg.max_delay,
            );
            // Never shorten a slot a concurrent reservation claimed.
            st.next_allowed = st.next_allowed.max(now + d);
        }
        if !user.is_empty() {
            if let Ok(mut map) = self.by_user.lock() {
                let st = map.entry(user.to_string()).or_insert(FailState {
                    fails: 0,
                    next_allowed: now,
                });
                st.fails = st.fails.saturating_add(1);
                let d = Self::backoff(
                    st.fails,
                    self.cfg.threshold,
                    self.cfg.base_delay,
                    self.cfg.user_max_delay,
                );
                st.next_allowed = st.next_allowed.max(now + d);
            }
        }
    }

    /// A successful login resets both counters.
    pub fn record_success(&self, ip: IpAddr, user: &str) {
        if let Ok(mut map) = self.by_ip.lock() {
            map.remove(&ip);
        }
        if !user.is_empty() {
            if let Ok(mut map) = self.by_user.lock() {
                map.remove(user);
            }
        }
    }

    /// Drop long-expired entries so one-off scanners cannot grow the
    /// maps without bound. Runs only when a map is already large.
    fn prune(&self, now: Instant) {
        const PRUNE_AT: usize = 10_000;
        if let Ok(mut map) = self.by_ip.lock() {
            if map.len() >= PRUNE_AT {
                map.retain(|_, st| st.next_allowed > now);
            }
        }
        if let Ok(mut map) = self.by_user.lock() {
            if map.len() >= PRUNE_AT {
                map.retain(|_, st| st.next_allowed > now);
            }
        }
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
        }
    }

    #[test]
    fn backoff_starts_after_threshold_and_doubles_to_cap() {
        let t = AuthThrottle::new(test_cfg());
        let ip: IpAddr = "198.51.100.7".parse().unwrap();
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
    fn other_ip_is_not_locked_out_by_attacker() {
        let t = AuthThrottle::new(test_cfg());
        let attacker: IpAddr = "198.51.100.9".parse().unwrap();
        let victim_home: IpAddr = "203.0.113.4".parse().unwrap();
        for _ in 0..10 {
            t.record_failure(attacker, "alice");
        }
        // The legitimate user's own IP sees only the soft username
        // delay (<= user cap), never the hard IP backoff.
        let d = t.delay_for(victim_home, "alice");
        assert!(
            d <= Duration::from_millis(200),
            "victim must not inherit attacker IP delay, got {d:?}"
        );
        assert!(
            t.delay_for(attacker, "alice") > Duration::from_millis(200),
            "attacker IP must be hard-delayed"
        );
    }

    #[test]
    fn success_resets_counters() {
        let t = AuthThrottle::new(test_cfg());
        let ip: IpAddr = "198.51.100.11".parse().unwrap();
        for _ in 0..8 {
            t.record_failure(ip, "bob");
        }
        assert!(t.delay_for(ip, "bob") > Duration::ZERO);
        t.record_success(ip, "bob");
        assert_eq!(t.delay_for(ip, "bob"), Duration::ZERO);
    }

    #[test]
    fn reserve_staggers_parallel_burst_and_counts_empty_user_ip() {
        // M2-3: parallel attempts checked before any failure lands
        // must not all see the same short delay. Each reservation
        // claims the next slot, so waits strictly increase.
        let t = AuthThrottle::new(test_cfg());
        let ip: IpAddr = "198.51.100.20".parse().unwrap();
        // Cross the threshold the reserved way (5 reservations).
        for _ in 0..5 {
            assert_eq!(t.reserve_for(ip, "alice"), Duration::ZERO);
        }
        let w1 = t.reserve_for(ip, "alice");
        let w2 = t.reserve_for(ip, "alice");
        let w3 = t.reserve_for(ip, "alice");
        assert!(w1 > Duration::ZERO, "first post-threshold wait: {w1:?}");
        assert!(w2 > w1, "waits must stagger: {w1:?} < {w2:?}");
        assert!(w3 > w2, "waits must stagger: {w2:?} < {w3:?}");
        // Empty-username attempts still get the per-IP delay.
        let ip2: IpAddr = "198.51.100.21".parse().unwrap();
        for _ in 0..6 {
            t.record_failure(ip2, "");
        }
        assert!(
            t.delay_for(ip2, "") > Duration::ZERO,
            "empty user must still be IP-delayed"
        );
        assert!(
            t.reserve_for(ip2, "") > Duration::ZERO,
            "empty user must still reserve an IP slot"
        );
    }

    #[test]
    fn disabled_throttle_never_delays() {
        let mut c = test_cfg();
        c.enabled = false;
        let t = AuthThrottle::new(c);
        let ip: IpAddr = "198.51.100.12".parse().unwrap();
        for _ in 0..20 {
            t.record_failure(ip, "carol");
        }
        assert_eq!(t.delay_for(ip, "carol"), Duration::ZERO);
    }
}
