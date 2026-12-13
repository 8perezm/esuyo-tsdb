//! OS randomness and constant-time comparison helpers (security fixes
//! for Findings 2 and 10). All security-sensitive randomness (auth
//! salts, SCRAM nonces, handshake nonces, cancel secrets) comes from
//! the operating system via `getrandom` and fails closed on error:
//! callers propagate the error instead of falling back to a
//! predictable hand-rolled PRNG.

#[derive(Debug)]
pub(crate) struct RngError(String);

impl std::fmt::Display for RngError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for RngError {}

/// Fill `n` bytes from the OS RNG; fails closed on OS RNG error.
pub(crate) fn fill_vec(n: usize) -> Result<Vec<u8>, RngError> {
    let mut buf = vec![0u8; n];
    getrandom::fill(&mut buf).map_err(|e| RngError(format!("OS RNG unavailable: {e}")))?;
    Ok(buf)
}

/// Constant-time equality for secret byte strings (passwords, proofs,
/// stored keys, HMACs, cancel secrets). The length difference is
/// folded into the accumulator; the loop runs over the longer input
/// and indexes are guarded by length only (lengths are not treated
/// as secret, matching `subtle`'s slice comparison).
pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    let n = a.len().max(b.len());
    for i in 0..n {
        let x = if i < a.len() { a[i] } else { 0 };
        let y = if i < b.len() { b[i] } else { 0 };
        diff |= usize::from(x ^ y);
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fill_vec_len_and_uniqueness() {
        let a = fill_vec(32).expect("os rng");
        let b = fill_vec(32).expect("os rng");
        assert_eq!(a.len(), 32);
        assert_eq!(fill_vec(0).expect("os rng").len(), 0);
        assert_ne!(a, b);
    }

    #[test]
    fn constant_time_eq_cases() {
        assert!(constant_time_eq(b"", b""));
        assert!(constant_time_eq(b"secret", b"secret"));
        assert!(!constant_time_eq(b"secret", b"secreu"));
        assert!(!constant_time_eq(b"secret", b"secre"));
        assert!(!constant_time_eq(b"secre", b"secret"));
        assert!(!constant_time_eq(b"", b"x"));
    }
}
