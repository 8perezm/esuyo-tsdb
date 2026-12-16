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
    /// Signed count of `+Infinity` inputs (H4). Kept separate from
    /// the finite tiers so frame subtraction can remove an infinity
    /// again and recover the finite remainder; plain `sum += x`
    /// semantics poisoned every later prefix with NaN. `i32` (not
    /// `i64`) keeps the accumulator at 40 bytes so prefix vectors
    /// and per-row `total()` copies stay cache-cheap; counts above
    /// `i32::MAX` rows saturate, which is indistinguishable from
    /// the true count for every `total()` decision.
    pos_inf: i32,
    /// Signed count of `-Infinity` inputs.
    neg_inf: i32,
    /// Signed count of NaN inputs.
    nan: i32,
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

    /// Compensated add of one value. Non-finite inputs are counted
    /// separately (never folded into the finite tiers), so a later
    /// [`remove`](Self::remove) or prefix [`diff`](Self::diff) can
    /// bring the finite remainder back exactly (H4) while
    /// [`total`](Self::total) still follows PostgreSQL: any NaN, or
    /// both infinities present, yields NaN; a surviving single
    /// infinity yields that infinity.
    #[inline(always)]
    pub(crate) fn push(&mut self, x: f64) {
        // One mask test classifies finite vs non-finite (exponent all
        // ones); the finite case — the overwhelmingly common one in
        // sliding-window kernels — takes the straight-line path with
        // a single predictable branch instead of the previous
        // `is_nan` + two infinity comparisons (the round-2 review
        // measured the counter tracking at 15-21% on the window
        // workload, so the hot path must not pay per-value for the
        // counters at all).
        if x.to_bits() & 0x7ff0_0000_0000_0000 != 0x7ff0_0000_0000_0000 {
            self.push_finite(x);
            return;
        }
        if x.is_nan() {
            self.nan = self.nan.saturating_add(1);
        } else if x > 0.0 {
            self.pos_inf = self.pos_inf.saturating_add(1);
        } else {
            self.neg_inf = self.neg_inf.saturating_add(1);
        }
    }

    /// Compensated add of a value the caller has already verified
    /// finite (no classification work at all).
    #[inline(always)]
    pub(crate) fn push_finite(&mut self, x: f64) {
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

    /// Compensated removal of one previously pushed value (the
    /// sliding-frame counterpart of [`push`](Self::push); unlike
    /// `push(-x)` it also un-counts a non-finite input). Finite
    /// values are removed by pushing their negation.
    #[inline(always)]
    pub(crate) fn remove(&mut self, x: f64) {
        // Finite case first with the same single mask test as
        // `push`: it goes straight to `push_finite(-x)` without
        // re-classifying the negated value (the old body paid
        // three comparisons in `remove` plus three more in the
        // nested `push` for every leaving row).
        if x.to_bits() & 0x7ff0_0000_0000_0000 != 0x7ff0_0000_0000_0000 {
            self.push_finite(-x);
        } else if x.is_nan() {
            self.nan = self.nan.saturating_sub(1);
        } else if x > 0.0 {
            self.pos_inf = self.pos_inf.saturating_sub(1);
        } else {
            self.neg_inf = self.neg_inf.saturating_sub(1);
        }
    }

    /// Merge another partial accumulator with sign `+1` (merge) or `-1`
    /// (frame subtraction). Exponents are aligned to the larger one so
    /// components are only ever scaled *down*, never into overflow.
    /// Non-finite counters combine with the same sign, so a prefix
    /// difference cancels the infinities of the subtracted prefix.
    #[inline]
    fn combine(&mut self, other: Self, sign: f64) {
        let (pos, neg, nan) = if sign < 0.0 {
            (
                self.pos_inf.saturating_sub(other.pos_inf),
                self.neg_inf.saturating_sub(other.neg_inf),
                self.nan.saturating_sub(other.nan),
            )
        } else {
            (
                self.pos_inf.saturating_add(other.pos_inf),
                self.neg_inf.saturating_add(other.neg_inf),
                self.nan.saturating_add(other.nan),
            )
        };
        self.pos_inf = pos;
        self.neg_inf = neg;
        self.nan = nan;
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

    /// Rebuild an accumulator from its tier state (the sliding
    /// window fast lane in `exec` keeps the tiers in locals and
    /// re-enters this type on the first non-finite/overflow row).
    #[inline(always)]
    pub(crate) fn from_parts(
        sum: f64,
        corr: f64,
        corr2: f64,
        exp: i32,
        pos_inf: i32,
        neg_inf: i32,
        nan: i32,
    ) -> Self {
        Self {
            sum,
            corr,
            corr2,
            exp,
            pos_inf,
            neg_inf,
            nan,
        }
    }

    /// Reconstruct the real (unscaled) total. Non-finite counters
    /// dominate exactly like PostgreSQL's serial `float8` sum for
    /// the values actually present in this accumulator.
    #[inline(always)]
    pub(crate) fn total(&self) -> f64 {
        // Fast path: no non-finite input has ever been counted
        // (one combined test instead of three counter branches on
        // every window row).
        if self.pos_inf | self.neg_inf | self.nan == 0 {
            if !self.sum.is_finite() {
                return self.sum;
            }
            let s = (self.sum + self.corr) + self.corr2;
            return Self::scale(s, self.exp);
        }
        if self.nan > 0 || (self.pos_inf > 0 && self.neg_inf > 0) {
            return f64::NAN;
        }
        if self.pos_inf > 0 {
            return f64::INFINITY;
        }
        if self.neg_inf > 0 {
            return f64::NEG_INFINITY;
        }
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

    #[test]
    fn push_finite_and_remove_match_push() {
        // The finite fast path (single exponent-mask test) must be
        // bit-identical to the classifying `push`, including the
        // scaled-overflow regime, and `remove` of a finite value
        // must match `push(-x)`.
        let xs = [1e308, 1e308, -1e308, 0.1, -0.0, 1e-300, 42.0];
        let mut a = CompensatedSum::default();
        let mut b = CompensatedSum::default();
        for &x in &xs {
            a.push(x);
            b.push_finite(x);
        }
        assert_eq!(a.total(), b.total());
        a.remove(42.0);
        b.push(-42.0);
        assert_eq!(a.total(), b.total());
        // Non-finite classification via the mask: -Inf counts as
        // negative infinity, NaN payloads as NaN.
        let mut c = acc(&[f64::NEG_INFINITY, 1.0]);
        assert_eq!(c.total(), f64::NEG_INFINITY);
        c.remove(f64::NEG_INFINITY);
        assert_eq!(c.total(), 1.0);
        let mut d = CompensatedSum::default();
        d.push(f64::from_bits(0x7ff8_0000_0000_0001));
        assert!(d.total().is_nan());
        d.remove(f64::from_bits(0xfff8_0000_0000_0000));
        assert_eq!(d.total(), 0.0, "any NaN payload un-counts NaN");
    }

    #[test]
    fn nonfinite_counters_recover_after_removal() {
        // H4: removing a counted infinity/NaN restores the finite
        // remainder exactly, instead of leaving a NaN-poisoned tier set.
        let mut s = acc(&[f64::INFINITY, 1.0, 2.0]);
        assert!(s.total().is_infinite());
        s.remove(f64::INFINITY);
        assert_eq!(s.total(), 3.0);

        let mut s = acc(&[f64::INFINITY, f64::NEG_INFINITY, 5.0]);
        assert!(s.total().is_nan());
        s.remove(f64::INFINITY);
        s.remove(f64::NEG_INFINITY);
        assert_eq!(s.total(), 5.0);

        let mut s = acc(&[f64::NAN, 7.0]);
        assert!(s.total().is_nan());
        s.remove(f64::NAN);
        assert_eq!(s.total(), 7.0);
    }

    #[test]
    fn prefix_diff_with_infinity_recovers_suffix() {
        // H4: suffix frame after an infinity-containing prefix is
        // finite (prefix subtraction cancels the counters).
        let prefix = acc(&[f64::INFINITY]);
        let full = acc(&[f64::INFINITY, 0.1, 0.3]);
        let suffix = CompensatedSum::diff(full, prefix);
        assert!(
            (suffix - 0.4).abs() < 1e-15,
            "suffix sum must recover 0.4, got {suffix}"
        );
        // And a suffix that still contains the infinity stays infinite.
        let full2 = acc(&[1.0, f64::INFINITY]);
        assert!(CompensatedSum::diff(full2, acc(&[1.0])).is_infinite());
    }
}
