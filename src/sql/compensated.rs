//! Shared compensated accumulator for every floating-point `SUM`/`AVG`
//! (and derived aggregates) in the engine.
//!
//! A plain `sum += x` loses low-order bits whenever magnitudes differ, and
//! can be arbitrarily wrong when large values cancel (`+1e300` followed by
//! `-1e300` discards a small running total). Neumaier compensation carries
//! the rounding residuals alongside the running total, so the final value
//! is the correctly-rounded (or at most one ULP away) sum of the inputs
//! regardless of evaluation order. Partial accumulators merge their
//! residuals too, so results are independent of thread count, chunking and
//! seal state.
//!
//! # Overflow semantics (F1)
//!
//! All tiers are kept in a *scaled* space: `sum`, `corr` and `corr2` are the
//! real total divided by `2^exp`. Before an addition would overflow the top
//! tier, every tier is halved and `exp` is incremented, so a later value of
//! the opposite sign can bring a finite total back into range. Consequently
//! `1e308 + 1e308 - 1e308` yields the exact finite `1e308` on **every**
//! path (plain, filtered, GROUP BY, SAMPLE BY and window frames). A total
//! that is genuinely too large to represent (e.g. `1e308 + 1e308`) still
//! overflows to `Infinity` on every path, never to SQL `NULL`. Only a real
//! `+Infinity`/`-Infinity` input produces a non-finite total, exactly as
//! PostgreSQL's `float8` sum does.

/// Three-tier Neumaier compensated sum with adaptive binary scaling.
///
/// The third residual tier (`corr2`) is needed for one-ULP accuracy when a
/// large residual accumulates and then small residuals arrive (adversarial
/// `1e16`/`1e-300` mixes); two tiers alone lose a couple of ULPs.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct CompensatedSum {
    /// Running total in scaled space (real total is `sum * 2^exp`).
    sum: f64,
    /// First rounding residual, same scale as `sum`.
    corr: f64,
    /// Second rounding residual, same scale as `sum`.
    corr2: f64,
    /// Binary scale exponent applied to all three tiers on output.
    exp: i32,
}

impl CompensatedSum {
    /// Knuth's branchless two-sum: `a + b == hi + lo` exactly for finite
    /// inputs. Branchless keeps hot loops vectorisation-friendly.
    #[inline]
    pub(crate) fn two_sum(a: f64, b: f64) -> (f64, f64) {
        let s = a + b;
        let bv = s - a;
        let av = s - bv;
        (s, (a - av) + (b - bv))
    }

    /// Multiply by a power of two; `exp == 0` (the overwhelmingly common
    /// case) is free. A power-of-two multiply is exact unless it underflows.
    #[inline(always)]
    fn scale(x: f64, exp: i32) -> f64 {
        if exp == 0 {
            x
        } else {
            x * 2.0_f64.powi(exp)
        }
    }

    /// Fold a rounding residual into the compensation tiers.
    #[inline(always)]
    fn carry(&mut self, residual: f64) {
        let (u, f) = Self::two_sum(self.corr, residual);
        self.corr = u;
        self.corr2 += f;
    }

    /// Add a value that is already expressed in the current scaled space,
    /// rescaling once if the top tier would overflow. Both operands are at
    /// most `f64::MAX`, so halving both always produces a finite sum.
    #[inline(always)]
    fn add_scaled(&mut self, v: f64) {
        let (t, e) = Self::two_sum(self.sum, v);
        if t.is_finite() {
            self.sum = t;
            self.carry(e);
        } else {
            self.sum *= 0.5;
            self.corr *= 0.5;
            self.corr2 *= 0.5;
            self.exp += 1;
            let (t, e) = Self::two_sum(self.sum, v * 0.5);
            self.sum = t;
            self.carry(e);
        }
    }

    /// Compensated add of one value.
    #[inline(always)]
    pub(crate) fn push(&mut self, x: f64) {
        // Once a genuine infinity (or NaN from +/-Inf mixing) has been
        // seen, keep the engine's usual propagation: later finite values
        // cannot bring it back, exactly like plain `sum += x`.
        if !self.sum.is_finite() || !x.is_finite() {
            self.sum += x;
            return;
        }
        // The overwhelmingly common case keeps the original straight-line
        // Neumaier recurrence: no scaling and no residual rescaling work.
        // The overflow branch is cold and handled by `add_scaled`.
        if self.exp == 0 {
            let (t, e) = Self::two_sum(self.sum, x);
            if t.is_finite() {
                let (u, f) = Self::two_sum(self.corr, e);
                self.sum = t;
                self.corr = u;
                self.corr2 += f;
                return;
            }
        }
        let v = Self::scale(x, -self.exp);
        self.add_scaled(v);
    }

    /// Merge another partial accumulator with sign `+1` (merge) or `-1`
    /// (frame subtraction). Exponents are aligned to the larger one so
    /// components are only ever scaled *down*, never into overflow.
    #[inline]
    fn combine(&mut self, other: Self, sign: f64) {
        if !self.sum.is_finite() || !other.sum.is_finite() {
            self.sum += sign * (other.sum + other.corr + other.corr2);
            return;
        }
        let target = self.exp.max(other.exp);
        if self.exp < target {
            let shift = self.exp - target;
            self.sum = Self::scale(self.sum, shift);
            self.corr = Self::scale(self.corr, shift);
            self.corr2 = Self::scale(self.corr2, shift);
            self.exp = target;
        }
        let shift = other.exp - target;
        self.add_scaled(sign * Self::scale(other.sum, shift));
        self.add_scaled(sign * Self::scale(other.corr, shift));
        self.add_scaled(sign * Self::scale(other.corr2, shift));
    }

    /// Merge another partial accumulator, including all residuals, so a
    /// parallel/chunked fold equals a serial fold (within one ULP of
    /// exact) regardless of how the work was partitioned. The exact value
    /// of a partial is `(sum + corr + corr2) * 2^exp`.
    #[inline]
    pub(crate) fn merge(&mut self, other: Self) {
        self.combine(other, 1.0);
    }

    /// Subtract another partial accumulator (compensated frame subtraction)
    /// and leave the difference in `self`.
    #[inline]
    pub(crate) fn sub_assign(&mut self, other: Self) {
        self.combine(other, -1.0);
    }

    /// Compensated difference of two prefix accumulators.
    #[inline]
    pub(crate) fn diff(a: Self, b: Self) -> f64 {
        let mut out = a;
        out.sub_assign(b);
        out.total()
    }

    /// Reconstruct the real (unscaled) total.
    #[inline]
    pub(crate) fn total(self) -> f64 {
        if !self.sum.is_finite() {
            return self.sum;
        }
        let s = (self.sum + self.corr) + self.corr2;
        Self::scale(s, self.exp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn acc(xs: &[f64]) -> CompensatedSum {
        let mut a = CompensatedSum::default();
        for &x in xs {
            a.push(x);
        }
        a
    }

    #[test]
    fn overflow_cancels_to_exact_finite() {
        // F1: an intermediate +inf must not poison the final finite sum.
        assert_eq!(acc(&[1e308, 1e308, -1e308]).total(), 1e308);
        assert_eq!(acc(&[1e308, -1e308, 1e308]).total(), 1e308);
        assert_eq!(acc(&[-1e308, -1e308, 1e308]).total(), -1e308);
        // Serially over many binary exponents.
        let xs = vec![1e308; 40];
        let mut a = CompensatedSum::default();
        for &x in &xs {
            a.push(x);
        }
        for &x in &xs {
            a.push(-x);
        }
        assert_eq!(a.total(), 0.0);
    }

    #[test]
    fn genuine_overflow_is_infinite_not_nan() {
        let t = acc(&[1e308, 1e308]).total();
        assert!(t.is_infinite() && t.is_sign_positive(), "got {t}");
        let t = acc(&[-1e308, -1e308]).total();
        assert!(t.is_infinite() && t.is_sign_negative(), "got {t}");
    }

    #[test]
    fn cancellation_and_frame_subtraction() {
        let xs = [1.0, 2.0, 1e300, -1e300, 3.0];
        assert_eq!(acc(&xs).total(), 6.0);
        // Prefix difference must not lose the small 1+2 when the large
        // pair cancels between the two prefixes.
        let prefixes: Vec<CompensatedSum> = (0..=xs.len()).map(|n| acc(&xs[..n])).collect();
        assert_eq!(CompensatedSum::diff(prefixes[5], prefixes[0]), 6.0);
        assert_eq!(CompensatedSum::diff(prefixes[5], prefixes[1]), 5.0);
        assert_eq!(CompensatedSum::diff(prefixes[4], prefixes[0]), 3.0);
        // Sliding `ROWS BETWEEN 2 PRECEDING`: add the entering row,
        // compensated-subtract the row leaving the frame.
        let mut s = CompensatedSum::default();
        let expected = [1.0, 3.0, 1e300, 2.0, 3.0];
        for (i, &x) in xs.iter().enumerate() {
            s.push(x);
            if i >= 3 {
                s.push(-xs[i - 3]);
            }
            assert_eq!(s.total(), expected[i], "sliding row {i}");
        }
    }

    #[test]
    fn merge_matches_serial_across_exponents() {
        let parts = [
            vec![1e308, 1e308, -1e308],
            vec![1.0, 2.0, -1e308, 1e308],
            vec![3.0, -1e308],
        ];
        let mut all = CompensatedSum::default();
        let mut merged = CompensatedSum::default();
        for p in &parts {
            let a = acc(p);
            merged.merge(a);
            for &x in p {
                all.push(x);
            }
        }
        assert_eq!(merged.total(), all.total());
        assert_eq!(merged.total(), 6.0);
    }

    #[test]
    fn three_tier_accuracy_retained() {
        // The adversarial mix that made a two-tier accumulator lose ULPs.
        let xs = [1e16, 1.0, -1e16, 1e-300, 1e-300];
        let got = acc(&xs).total();
        let exact = 1.0f64 + 1e-300 + 1e-300;
        assert!(
            got == exact || (got - exact).abs() <= f64::EPSILON * exact.abs(),
            "got {got} exact {exact}"
        );
    }

    #[test]
    fn infinity_propagation_unchanged() {
        let inf = acc(&[f64::INFINITY]).total();
        assert!(inf.is_infinite());
        let nan = acc(&[f64::INFINITY, f64::NEG_INFINITY]).total();
        assert!(nan.is_nan());
    }
}
