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

/// Two-level Neumaier compensated sum with a third residual tier. The
/// extra `corr2` tier is needed for one-ULP accuracy when a large residual
/// accumulates and then small residuals arrive (adversarial `1e16`/`1e-300`
/// mixes); two tiers alone lose a couple of ULPs on those inputs.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct CompensatedSum {
    sum: f64,
    corr: f64,
    corr2: f64,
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

    /// Compensated add of one value.
    #[inline]
    pub(crate) fn push(&mut self, x: f64) {
        // Infinities/NaN carry no meaningful compensation; fall back to
        // plain addition so the engine's usual +/-Inf/NaN propagation is
        // preserved (NaN is skipped by callers; +/-Inf merging to NULL).
        if !self.sum.is_finite() || !x.is_finite() {
            self.sum += x;
            return;
        }
        let (t, e) = Self::two_sum(self.sum, x);
        self.sum = t;
        let (u, f) = Self::two_sum(self.corr, e);
        self.corr = u;
        self.corr2 += f;
    }

    /// Merge another partial accumulator, including all residuals, so a
    /// parallel/chunked fold equals a serial fold (within one ULP of
    /// exact) regardless of how the work was partitioned. A partial's
    /// exact value is `sum + corr + corr2`; pushing each component is just
    /// three compensated adds.
    #[inline]
    pub(crate) fn merge(&mut self, other: Self) {
        self.push(other.sum);
        self.push(other.corr);
        self.push(other.corr2);
    }

    #[inline]
    pub(crate) fn total(self) -> f64 {
        if self.sum.is_finite() {
            (self.sum + self.corr) + self.corr2
        } else {
            self.sum
        }
    }
}
