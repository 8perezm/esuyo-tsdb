//! Exact decimal arithmetic for the `numeric` type (design §6.3, task N3).
//!
//! One canonical in-memory form, tiered representation: a small
//! (`i64` coefficient) or wide (`i128` coefficient) finite value, an
//! unbounded finite value (magnitude in base-1e9 limbs), or a special
//! (`NaN`, `±Infinity`). `scale` is the arithmetic exponent
//! (`value = coeff × 10^-scale`, may be negative); `dscale` is the
//! PostgreSQL display scale (fractional digits printed, trailing
//! zeros preserved). Equality and ordering are by *value*, never by
//! representation: `1.0` equals `1.00`.
//!
//! No external decimal crate (§3.5): schoolbook limb arithmetic is
//! sized to the tiers actually stored. Guards refuse results beyond
//! PostgreSQL's maxima (131072 digits before the point, 16383 after)
//! with `22003` instead of attempting a catastrophe.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};

use crate::error::{Error, Result};

/// PostgreSQL maxima: digits before the decimal point / after it.
pub const MAX_DIGITS_BEFORE_POINT: i64 = 131_072;
/// Digits after the point (storage display-scale mask is 16383).
#[allow(dead_code)]
pub const MAX_DIGITS_AFTER_POINT: i64 = 16_383;
/// Total coefficient digits we will materialise in one operation.
pub const MAX_COEFF_DIGITS: usize = 200_000;

/// `10^scale` for `0..=22`, each exactly representable as `f64`
/// (5^22 < 2^53 and 2^22 is an exact power of two). Used by the
/// allocation-free `Decimal::to_f64` fast path.
const POW10_F64: [f64; 23] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
];

/// An exact decimal value (design §6.3).
#[derive(Debug, Clone)]
pub enum Decimal {
    /// Finite, `i64` coefficient.
    Small {
        /// Signed coefficient (`value = coeff × 10^-scale`).
        coeff: i64,
        /// Arithmetic scale (may be negative).
        scale: i32,
        /// Display scale (fractional digits printed; `0` minimum in
        /// practice, but kept exact for round/trunc results).
        dscale: i16,
    },
    /// Finite, `i128` coefficient (≤ 38 digits).
    Wide {
        /// Signed coefficient.
        coeff: i128,
        /// Arithmetic scale.
        scale: i32,
        /// Display scale.
        dscale: i16,
    },
    /// Finite, unbounded coefficient: magnitude in base-1e9 limbs
    /// (little-endian), sign in `neg`. Empty limbs = zero.
    Big {
        /// Sign (always `false` for zero).
        neg: bool,
        /// Magnitude limbs, base 1e9, little-endian, trimmed.
        coeff: Vec<u32>,
        /// Arithmetic scale.
        scale: i32,
        /// Display scale.
        dscale: i16,
    },
    /// `NaN` (greater than every non-NaN value, per PostgreSQL).
    Nan,
    /// `+Infinity`.
    PosInf,
    /// `-Infinity`.
    NegInf,
}

impl Decimal {
    // ------------------------------------------------------------------
    // Constructors
    // ------------------------------------------------------------------

    /// Zero with display scale `dscale` (unsigned, per PG).
    pub fn zero(dscale: i16) -> Decimal {
        Decimal::Small {
            coeff: 0,
            scale: i32::from(dscale.max(0)),
            dscale,
        }
    }

    /// `NaN`.
    pub fn nan() -> Decimal {
        Decimal::Nan
    }

    /// From an `i64` (scale 0, dscale 0).
    pub fn from_i64(v: i64) -> Decimal {
        Decimal::Small {
            coeff: v,
            scale: 0,
            dscale: 0,
        }
    }

    /// From an `i32`.
    pub fn from_i32(v: i32) -> Decimal {
        Decimal::from_i64(i64::from(v))
    }

    /// From an `i128`, in the smallest tier that holds it.
    pub fn from_i128(v: i128) -> Decimal {
        match i64::try_from(v) {
            Ok(c) => Decimal::Small {
                coeff: c,
                scale: 0,
                dscale: 0,
            },
            Err(_) => Decimal::Wide {
                coeff: v,
                scale: 0,
                dscale: 0,
            },
        }
    }

    /// From a `u64` (e.g. a count), smallest tier.
    pub fn from_u64(v: u64) -> Decimal {
        match i64::try_from(v) {
            Ok(c) => Decimal::from_i64(c),
            Err(_) => Decimal::Wide {
                coeff: i128::from(v),
                scale: 0,
                dscale: 0,
            },
        }
    }

    /// A fixed-tier column value: `coeff × 10^-scale` with display
    /// scale `max(scale, 0)` (the PG dscale of a typmod-constrained
    /// column, including negative scales).
    pub fn from_coeff8(coeff: i64, scale: i32) -> Decimal {
        Decimal::Small {
            coeff,
            scale,
            dscale: scale.max(0).min(i16::MAX as i32) as i16,
        }
    }

    /// [`Decimal::from_coeff8`] for the 16-byte tier.
    pub fn from_coeff16(coeff: i128, scale: i32) -> Decimal {
        Decimal::Wide {
            coeff,
            scale,
            dscale: scale.max(0).min(i16::MAX as i32) as i16,
        }
    }

    /// From an `f64` through its shortest round-trip decimal text
    /// (decision D12: PG `float8 → numeric` semantics, so
    /// `0.1::float8::numeric = 0.1`). NaN/±Inf map to the specials;
    /// callers that store into a column handle NaN-as-NULL first.
    pub fn from_f64(f: f64) -> Decimal {
        if f.is_nan() {
            return Decimal::Nan;
        }
        if f.is_infinite() {
            return if f > 0.0 {
                Decimal::PosInf
            } else {
                Decimal::NegInf
            };
        }
        if f == 0.0 {
            return Decimal::zero(0);
        }
        // Rust's Display is a shortest round-trip form for f64.
        Decimal::parse(&format!("{f}")).unwrap_or(Decimal::Nan)
    }

    /// [`Decimal::from_f64`] for `f32` (shortest round-trip on the
    /// `f32` value, PG `float4 → numeric`).
    pub fn from_f32(f: f32) -> Decimal {
        if f.is_nan() {
            return Decimal::Nan;
        }
        if f.is_infinite() {
            return if f > 0.0 {
                Decimal::PosInf
            } else {
                Decimal::NegInf
            };
        }
        if f == 0.0 {
            return Decimal::zero(0);
        }
        Decimal::parse(&format!("{f}")).unwrap_or(Decimal::Nan)
    }

    /// Parse PostgreSQL `numeric_in` syntax: optional sign, digits
    /// with an optional decimal point, optional exponent, PG
    /// specials (`NaN`, `Infinity`/`inf` with optional sign), PG16
    /// digit-group underscores between digits, surrounding
    /// whitespace tolerated.
    pub fn parse(input: &str) -> Result<Decimal> {
        let bad = || Error::TypeError(format!("invalid input syntax for type numeric: {input:?}"));
        let text = input.trim();
        if text.is_empty() {
            return Err(bad());
        }
        let lower = text.to_ascii_lowercase();
        let (sign_word, rest) = match lower.strip_prefix('-') {
            Some(r) => (true, r),
            None => (false, lower.strip_prefix('+').unwrap_or(&lower)),
        };
        match rest {
            "nan" => return Ok(Decimal::Nan),
            "infinity" | "inf" => {
                return Ok(if sign_word {
                    Decimal::NegInf
                } else {
                    Decimal::PosInf
                })
            }
            _ => {}
        }
        // Finite syntax on the original-cased bytes (digits only matter).
        let bytes = text.as_bytes();
        let mut i = 0usize;
        let mut neg = false;
        if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
            neg = bytes[i] == b'-';
            i += 1;
        }
        let mut digits: Vec<u8> = Vec::new();
        let mut frac_digits: i64 = 0;
        let mut seen_digit = false;
        let mut seen_dot = false;
        let mut prev_underscore_ok = false;
        while i < bytes.len() {
            let c = bytes[i];
            match c {
                b'0'..=b'9' => {
                    digits.push(c);
                    seen_digit = true;
                    prev_underscore_ok = true;
                    if seen_dot {
                        frac_digits += 1;
                    }
                    i += 1;
                }
                b'.' if !seen_dot => {
                    seen_dot = true;
                    prev_underscore_ok = false;
                    i += 1;
                }
                b'_' => {
                    // PG16: underscores only between digits.
                    if !prev_underscore_ok || i + 1 >= bytes.len() || !bytes[i + 1].is_ascii_digit()
                    {
                        return Err(bad());
                    }
                    prev_underscore_ok = false;
                    i += 1;
                }
                b'e' | b'E' => break,
                _ => return Err(bad()),
            }
        }
        if !seen_digit {
            return Err(bad());
        }
        let mut exp: i64 = 0;
        if i < bytes.len() {
            // Exponent part.
            i += 1;
            let mut exp_neg = false;
            if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
                exp_neg = bytes[i] == b'-';
                i += 1;
            }
            let start = i;
            let mut v: i64 = 0;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                v = v
                    .checked_mul(10)
                    .and_then(|x| x.checked_add(i64::from(bytes[i] - b'0')))
                    .ok_or_else(|| Error::Overflow("numeric field overflow".into()))?;
                i += 1;
            }
            if i == start {
                return Err(bad());
            }
            exp = if exp_neg { -v } else { v };
        }
        if i != bytes.len() {
            return Err(bad());
        }
        if digits.len() > MAX_COEFF_DIGITS {
            return Err(Error::Overflow("numeric field overflow".into()));
        }
        // Strip leading zeros for the magnitude; digit *count* for the
        // guards uses the adjusted exponent below. A hostile exponent up
        // to i64::MAX can make `frac_digits - exp` overflow i64, so keep
        // every derived quantity checked (debug builds panic on wrap).
        let ovf = || Error::Overflow("numeric field overflow".into());
        let scale64 = frac_digits.checked_sub(exp).ok_or_else(ovf)?;
        let first = digits.iter().position(|&d| d != b'0');
        let mag_digits: Vec<u8> = match first {
            Some(pos) => digits[pos..].to_vec(),
            None => Vec::new(),
        };
        // PG maxima guards: digits before the point / after the point.
        if !mag_digits.is_empty() {
            let before = (mag_digits.len() as i64)
                .checked_sub(scale64)
                .ok_or_else(|| Error::Overflow("numeric field overflow".into()))?;
            if before > MAX_DIGITS_BEFORE_POINT {
                return Err(Error::Overflow("numeric field overflow".into()));
            }
            // Fractional digits actually present beyond the last
            // significant digit are bounded by the coeff size guard.
        }
        if scale64 > i32::MAX as i64 || scale64 < i32::MIN as i64 {
            return Err(Error::Overflow("numeric field overflow".into()));
        }
        let scale = scale64 as i32;
        let dscale64 = scale64.max(0);
        if dscale64 > i16::MAX as i64 {
            return Err(Error::Overflow("numeric field overflow".into()));
        }
        let dscale = dscale64 as i16;
        let mag = limbs_from_digit_bytes(&mag_digits);
        Ok(from_parts(neg, mag, scale, dscale))
    }

    // ------------------------------------------------------------------
    // Accessors
    // ------------------------------------------------------------------

    /// Whether this is `NaN`.
    pub fn is_nan(&self) -> bool {
        matches!(self, Decimal::Nan)
    }

    /// Whether this is `±Infinity`.
    pub fn is_infinite(&self) -> bool {
        matches!(self, Decimal::PosInf | Decimal::NegInf)
    }

    /// Whether this is a special (`NaN` or `±Infinity`).
    pub fn is_special(&self) -> bool {
        matches!(self, Decimal::Nan | Decimal::PosInf | Decimal::NegInf)
    }

    /// Whether the value is zero (specials are not zero).
    pub fn is_zero(&self) -> bool {
        match self {
            Decimal::Small { coeff, .. } => *coeff == 0,
            Decimal::Wide { coeff, .. } => *coeff == 0,
            Decimal::Big { coeff, .. } => coeff.is_empty(),
            _ => false,
        }
    }

    /// Arithmetic scale (`value = coeff × 10^-scale`); `0` for specials.
    pub fn scale(&self) -> i32 {
        match self {
            Decimal::Small { scale, .. }
            | Decimal::Wide { scale, .. }
            | Decimal::Big { scale, .. } => *scale,
            _ => 0,
        }
    }

    /// Display scale; `0` for specials.
    pub fn dscale(&self) -> i16 {
        match self {
            Decimal::Small { dscale, .. }
            | Decimal::Wide { dscale, .. }
            | Decimal::Big { dscale, .. } => *dscale,
            _ => 0,
        }
    }

    /// Sign of a finite (or negatively infinite) value; `false` for
    /// zero, +Inf and NaN.
    pub fn is_negative(&self) -> bool {
        match self {
            Decimal::Small { coeff, .. } => *coeff < 0,
            Decimal::Wide { coeff, .. } => *coeff < 0,
            Decimal::Big { neg, .. } => *neg,
            Decimal::NegInf => true,
            _ => false,
        }
    }

    /// Digit count of the coefficient magnitude (`0` for zero and specials).
    pub fn coeff_digits(&self) -> usize {
        match self {
            Decimal::Small { coeff, .. } => digit_count_u128(coeff.unsigned_abs() as u128),
            Decimal::Wide { coeff, .. } => digit_count_u128(coeff.unsigned_abs()),
            Decimal::Big { coeff, .. } => mag_digits_from_limbs(coeff).len(),
            _ => 0,
        }
    }

    /// Digits before the decimal point of the magnitude: positive for
    /// `|x| >= 1` shapes, zero or negative for fractions below 1
    /// (`123.45` → 3, `0.00123` → -2). Specials give `i64::MIN`-ish
    /// sentinels via `i64::MIN`/`MAX`; callers check `is_special` first.
    pub fn digits_before_point(&self) -> i64 {
        match self {
            Decimal::PosInf | Decimal::Nan => i64::MAX,
            Decimal::NegInf => i64::MAX,
            _ => self.coeff_digits() as i64 - i64::from(self.scale()),
        }
    }

    /// Negate (zero stays unsigned; NaN stays NaN).
    pub fn negated(&self) -> Decimal {
        match self {
            Decimal::Nan => Decimal::Nan,
            Decimal::PosInf => Decimal::NegInf,
            Decimal::NegInf => Decimal::PosInf,
            Decimal::Small {
                coeff,
                scale,
                dscale,
            } => Decimal::Small {
                coeff: coeff.wrapping_neg(),
                scale: *scale,
                dscale: *dscale,
            },
            Decimal::Wide {
                coeff,
                scale,
                dscale,
            } => Decimal::Wide {
                coeff: coeff.wrapping_neg(),
                scale: *scale,
                dscale: *dscale,
            },
            Decimal::Big {
                neg,
                coeff,
                scale,
                dscale,
            } => Decimal::Big {
                neg: !neg && !coeff.is_empty(),
                coeff: coeff.clone(),
                scale: *scale,
                dscale: *dscale,
            },
        }
    }

    /// Absolute value.
    pub fn abs(&self) -> Decimal {
        if self.is_negative() {
            self.negated()
        } else {
            self.clone()
        }
    }

    /// The exact coefficient as `i128` when the value's own scale
    /// representation fits (no rescaling): `Small`/`Wide` directly,
    /// `Big` only when the limbs fit.
    pub fn coeff_i128(&self) -> Option<i128> {
        match self {
            Decimal::Small { coeff, .. } => Some(i128::from(*coeff)),
            Decimal::Wide { coeff, .. } => Some(*coeff),
            Decimal::Big { coeff, .. } => limbs_to_i128(coeff),
            _ => None,
        }
    }

    /// This finite value's coefficient at `target_scale`, exact only:
    /// `Some` when rescaling to `target_scale` is exact and fits
    /// `i128`. Used by the fixed-tier storage writers (after the
    /// typmod rounding, where it is exact by construction) and by
    /// same-scale scan comparisons.
    pub fn coeff_i128_at_scale(&self, target_scale: i32) -> Option<i128> {
        if self.is_special() {
            return None;
        }
        let (neg, mag) = self.mag_parts();
        let cur = self.scale();
        let mag: u128 = if target_scale >= cur {
            let limbs = mul_pow10_mag(&mag, (target_scale - cur) as u64);
            limbs_to_u128(&limbs)?
        } else {
            let drop = (cur - target_scale) as usize;
            let digits = mag_digit_bytes(&mag);
            if digits.len() <= drop {
                if digits.iter().all(|&d| d == b'0') {
                    0
                } else {
                    return None;
                }
            } else {
                if digits[digits.len() - drop..].iter().any(|&d| d != b'0') {
                    return None;
                }
                let kept = &digits[..digits.len() - drop];
                // kept digits are few if the result fits i128; bail early.
                if kept.len() > 39 {
                    return None;
                }
                let mut v: u128 = 0;
                for &d in kept {
                    v = v.checked_mul(10)?.checked_add(u128::from(d - b'0'))?;
                }
                v
            }
        };
        if neg {
            if mag == (1u128 << 127) {
                Some(i128::MIN)
            } else {
                i128::try_from(mag).ok().map(|v| -v)
            }
        } else {
            i128::try_from(mag).ok()
        }
    }

    /// Signed coefficient for the i128 fast paths in `add`/`mul`/
    /// `div`/`rem`: `Small`/`Wide` only. (`coeff_i128` also accepts
    /// a `Big` whose limbs fit, but limb magnitudes there are
    /// unsigned, so the sign would need re-attaching — the fast
    /// paths decline `Big` and the limb kernels handle it.)
    fn i128_fast_coeff(&self) -> Option<i128> {
        match self {
            Decimal::Small { coeff, .. } => Some(i128::from(*coeff)),
            Decimal::Wide { coeff, .. } => Some(*coeff),
            _ => None,
        }
    }

    fn mag_parts(&self) -> (bool, Vec<u32>) {
        match self {
            Decimal::Small { coeff, .. } => {
                (*coeff < 0, mag_from_u128(coeff.unsigned_abs() as u128))
            }
            Decimal::Wide { coeff, .. } => (*coeff < 0, mag_from_u128(coeff.unsigned_abs())),
            Decimal::Big { neg, coeff, .. } => (*neg, coeff.clone()),
            _ => (false, Vec::new()),
        }
    }

    fn parts(&self) -> Parts {
        let (neg, mag) = self.mag_parts();
        Parts {
            neg: neg && !mag.is_empty(),
            mag,
            scale: self.scale(),
            dscale: self.dscale(),
        }
    }

    // ------------------------------------------------------------------
    // Display
    // ------------------------------------------------------------------

    /// PostgreSQL text output: plain decimal, never exponential,
    /// exactly `dscale` fractional digits (trailing zeros kept),
    /// unsigned zero, specials `NaN`/`Infinity`/`-Infinity`.
    pub fn to_display_string(&self) -> String {
        match self {
            Decimal::Nan => return "NaN".to_string(),
            Decimal::PosInf => return "Infinity".to_string(),
            Decimal::NegInf => return "-Infinity".to_string(),
            _ => {}
        }
        // Fast path (#312 round 2 speed): Small/Wide coefficients
        // whose arithmetic scale does not exceed the display scale
        // render straight from the coefficient magnitude — no limb
        // vectors. Rendering mirrors the general path below.
        let fast = match self {
            Decimal::Small {
                coeff,
                scale,
                dscale,
            } => Some((*coeff < 0, coeff.unsigned_abs() as u128, *scale, *dscale)),
            Decimal::Wide {
                coeff,
                scale,
                dscale,
            } => Some((*coeff < 0, coeff.unsigned_abs(), *scale, *dscale)),
            _ => None,
        };
        if let Some((neg, mag, scale, dscale)) = fast {
            let dsc = i64::from(dscale).max(0);
            if i64::from(scale) <= dsc && dsc <= 38 && scale >= -38 {
                if mag == 0 {
                    let mut out = String::from("0");
                    if dsc > 0 {
                        out.push('.');
                        out.extend(std::iter::repeat_n('0', dsc as usize));
                    }
                    return out;
                }
                let digits = mag.to_string();
                let pad = (dsc - i64::from(scale)) as usize;
                let int_len = digits.len() as i64 - i64::from(scale);
                let mut out = String::with_capacity(digits.len() + dsc as usize + 2);
                if neg {
                    out.push('-');
                }
                if int_len <= 0 {
                    out.push('0');
                } else if (int_len as usize) <= digits.len() {
                    out.push_str(&digits[..int_len as usize]);
                } else {
                    out.push_str(&digits);
                    out.extend(std::iter::repeat_n('0', int_len as usize - digits.len()));
                }
                if dsc > 0 {
                    out.push('.');
                    if int_len < 0 {
                        out.extend(std::iter::repeat_n('0', (-int_len) as usize));
                        out.push_str(&digits);
                    } else if (int_len as usize) < digits.len() {
                        out.push_str(&digits[int_len as usize..]);
                    }
                    out.extend(std::iter::repeat_n('0', pad));
                }
                return out;
            }
        }
        let p = self.parts();
        let dscale = i64::from(p.dscale).max(0) as usize;
        let digits = mag_digit_bytes(&p.mag); // ASCII, no leading zeros (empty = 0)
                                              // Effective digits at display scale: round half-away when the
                                              // arithmetic scale exceeds the display scale; pad conceptually
                                              // (via the rendering below) when it falls short.
        let (digits, disp_scale): (Vec<u8>, i32) = if i64::from(p.scale) > dscale as i64 {
            let rounded = round_mag_digits(&digits, (p.scale as usize) - dscale, true);
            (rounded, dscale as i32)
        } else {
            (digits, p.scale)
        };
        let is_zero_out = digits.is_empty() || digits.iter().all(|&d| d == b'0');
        let mut out = String::new();
        if p.neg && !is_zero_out {
            out.push('-');
        }
        if is_zero_out {
            out.push('0');
            if dscale > 0 {
                out.push('.');
                out.push_str(&"0".repeat(dscale));
            }
            return out;
        }
        // Pad the magnitude digits to the display scale
        // (`disp_scale <= dscale` here): with scale `dscale` the
        // integer part is everything before the last `dscale`
        // digits -- including trailing zeros implied by a negative
        // arithmetic scale (e.g. `1e3` has one digit at scale -3).
        let mut digits = digits;
        let pad = dscale as i64 - i64::from(disp_scale);
        if pad > 0 {
            digits.extend(std::iter::repeat_n(b'0', pad as usize));
        }
        let int_len = digits.len() as i64 - dscale as i64;
        if int_len <= 0 {
            out.push('0');
        } else {
            out.push_str(std::str::from_utf8(&digits[..int_len as usize]).unwrap_or("0"));
        }
        if dscale > 0 {
            out.push('.');
            if int_len < 0 {
                out.push_str(&"0".repeat((-int_len) as usize));
                out.push_str(std::str::from_utf8(&digits).unwrap_or(""));
            } else {
                out.push_str(std::str::from_utf8(&digits[int_len as usize..]).unwrap_or(""));
            }
        }
        out
    }

    /// Nearest `f64` (specials map to NaN/±Inf; huge magnitudes
    /// saturate to ±Inf through the text parse, matching a PG
    /// numeric→float8 cast closely enough for comparisons).
    pub fn to_f64(&self) -> f64 {
        match self {
            Decimal::Nan => f64::NAN,
            Decimal::PosInf => f64::INFINITY,
            Decimal::NegInf => f64::NEG_INFINITY,
            // Allocation-free exact path. For a Small coefficient with
            // magnitude <= 2^53 the integer converts to f64 exactly; for
            // scale 0..=22 the power of ten is also exactly representable
            // (5^22 < 2^53, and the factor 2^scale is exact). One division
            // is therefore the correctly rounded value, bit-identical to
            // parsing the decimal text. This is the hot path for SQL
            // float literals in INSERT/COPY and planning-time folds.
            Decimal::Small { coeff, scale, .. }
                if coeff.unsigned_abs() <= (1u64 << 53) && (0..=22).contains(scale) =>
            {
                if *coeff == 0 {
                    return 0.0;
                }
                (*coeff as f64) / POW10_F64[*scale as usize]
            }
            _ => {
                if self.is_zero() {
                    return 0.0;
                }
                let p = self.parts();
                let digits = mag_digit_bytes(&p.mag);
                let exp = digits.len() as i64 - i64::from(p.scale) - 1;
                // Use every significant digit: truncating to 25 digits
                // could move a value across an f64 rounding boundary.
                let mut s = String::with_capacity(digits.len() + 32);
                if p.neg {
                    s.push('-');
                }
                s.push((digits[0]) as char);
                if digits.len() > 1 {
                    s.push('.');
                    s.push_str(std::str::from_utf8(&digits[1..]).unwrap_or(""));
                }
                s.push('e');
                s.push_str(&exp.to_string());
                s.parse::<f64>().unwrap_or(if p.neg {
                    f64::NEG_INFINITY
                } else {
                    f64::INFINITY
                })
            }
        }
    }

    // ------------------------------------------------------------------
    // Rounding / typmod
    // ------------------------------------------------------------------

    /// Round half away from zero to `target_scale` digits after the
    /// point (negative rounds before the point). Result dscale is
    /// `max(target_scale, 0)`.
    pub fn round(&self, target_scale: i32) -> Decimal {
        self.round_impl(target_scale, true)
    }

    /// Truncate toward zero to `target_scale` digits after the point.
    pub fn trunc(&self, target_scale: i32) -> Decimal {
        self.round_impl(target_scale, false)
    }

    fn round_impl(&self, target_scale: i32, half_away: bool) -> Decimal {
        if self.is_special() {
            return self.clone();
        }
        let p = self.parts();
        let mag = shift_mag_scale(&p.mag, p.scale, target_scale, half_away);
        from_parts(p.neg, mag, target_scale, target_scale.max(0) as i16)
    }

    /// Apply a constrained typmod `(p, s)`: round half away from
    /// zero to scale `s`, then require `|coeff| < 10^p` (else
    /// `22003` "numeric field overflow", §5.3/§8.4). Specials pass
    /// through (PG `apply_typmod_special`); storage writers reject
    /// them for the fixed tiers. With `p = None` (unconstrained)
    /// this is the identity.
    pub fn apply_precision_scale(&self, precision: Option<u16>, scale: i16) -> Result<Decimal> {
        if precision.is_none() || self.is_special() {
            return Ok(self.clone());
        }
        let p = precision.expect("checked above");
        let rounded = self.round(i32::from(scale));
        if !rounded.is_zero() && rounded.coeff_digits() > usize::from(p) {
            return Err(Error::Overflow("numeric field overflow".into()));
        }
        Ok(rounded)
    }

    /// Convert to a fixed-tier column coefficient under `typmod`
    /// (PG encoding, §4.1): rounds/checks per
    /// [`Decimal::apply_precision_scale`], then extracts the
    /// coefficient at the typmod scale. Errors `22003` on specials
    /// (the fixed tiers have no special encoding — deviation §16
    /// until the variable tier) and on typmod overflow.
    pub fn to_fixed_coeff(&self, typmod: i32) -> Result<FixedCoeff> {
        use crate::types::{numeric_precision, numeric_scale};
        let precision = numeric_precision(typmod)
            .ok_or_else(|| Error::Overflow("numeric field overflow".into()))?;
        let scale = numeric_scale(typmod);
        if self.is_special() {
            return Err(Error::Overflow("numeric field overflow".into()));
        }
        let rounded = self.apply_precision_scale(Some(precision), scale)?;
        let s = i32::from(scale);
        match precision {
            1..=18 => {
                let c = rounded
                    .coeff_i128_at_scale(s)
                    .ok_or_else(|| Error::Overflow("numeric field overflow".into()))?;
                let c = i64::try_from(c)
                    .map_err(|_| Error::Overflow("numeric field overflow".into()))?;
                // Sentinel unreachable by the §5.3 invariant; guard anyway.
                if c == i64::MIN {
                    return Err(Error::Overflow("numeric field overflow".into()));
                }
                Ok(FixedCoeff::F8(c))
            }
            19..=38 => {
                let c = rounded
                    .coeff_i128_at_scale(s)
                    .ok_or_else(|| Error::Overflow("numeric field overflow".into()))?;
                if c == i128::MIN {
                    return Err(Error::Overflow("numeric field overflow".into()));
                }
                Ok(FixedCoeff::F16(c))
            }
            // Precision > 38 belongs to the variable tier (N6);
            // columns reject it at DDL time with 0A000, so this is
            // unreachable in storage paths — refuse rather than
            // silently truncating into i128.
            _ => Err(Error::Overflow("numeric field overflow".into())),
        }
    }

    // ------------------------------------------------------------------
    // Arithmetic (PG semantics, §8.3)
    // ------------------------------------------------------------------

    /// `self + other`; dscale = max of operands; specials per PG
    /// (`NaN + x = NaN`, `Inf + -Inf = NaN`).
    pub fn add(&self, other: &Decimal) -> Result<Decimal> {
        match (self, other) {
            (Decimal::Nan, _) | (_, Decimal::Nan) => return Ok(Decimal::Nan),
            (Decimal::PosInf, Decimal::NegInf) | (Decimal::NegInf, Decimal::PosInf) => {
                return Ok(Decimal::Nan)
            }
            (Decimal::PosInf, _) | (_, Decimal::PosInf) => return Ok(Decimal::PosInf),
            (Decimal::NegInf, _) | (_, Decimal::NegInf) => return Ok(Decimal::NegInf),
            _ => {}
        }
        // i128 fast path (P1b): align both coefficients at the
        // common scale in-register; any overflow declines to the
        // limb kernel below, which promotes to `Big` exactly as
        // before.
        if let (Some(ac), Some(bc)) = (self.i128_fast_coeff(), other.i128_fast_coeff()) {
            let scale = self.scale().max(other.scale());
            let aligned = |coeff: i128, from: i32| -> Option<i128> {
                coeff.checked_mul(pow10_i128(scale - from)?)
            };
            if let (Some(av), Some(bv)) = (aligned(ac, self.scale()), aligned(bc, other.scale())) {
                if let Some(sum) = av.checked_add(bv) {
                    return Ok(decimal_from_i128_scales(
                        sum,
                        scale,
                        self.dscale().max(other.dscale()),
                    ));
                }
            }
        }
        let a = self.parts();
        let b = other.parts();
        let scale = a.scale.max(b.scale);
        let dscale = a.dscale.max(b.dscale);
        let am = align_mag(&a.mag, a.scale, scale);
        let bm = align_mag(&b.mag, b.scale, scale);
        let (neg, mag) = if a.neg == b.neg {
            (a.neg, add_mag(&am, &bm))
        } else {
            match cmp_mag(&am, &bm) {
                Ordering::Equal => (false, Vec::new()),
                Ordering::Greater => (a.neg, sub_mag(&am, &bm)),
                Ordering::Less => (b.neg, sub_mag(&bm, &am)),
            }
        };
        Ok(from_parts(neg, mag, scale, dscale))
    }

    /// `self - other`.
    pub fn sub(&self, other: &Decimal) -> Result<Decimal> {
        self.add(&other.negated())
    }

    /// `self * other`; scale/dscale are the operand sums. Refuses
    /// results beyond the PG digit maxima with `22003`.
    pub fn mul(&self, other: &Decimal) -> Result<Decimal> {
        match (self, other) {
            (Decimal::Nan, _) | (_, Decimal::Nan) => return Ok(Decimal::Nan),
            (Decimal::PosInf, _)
            | (_, Decimal::PosInf)
            | (Decimal::NegInf, _)
            | (_, Decimal::NegInf) => {
                if self.is_zero() || other.is_zero() {
                    return Ok(Decimal::Nan);
                }
                return Ok(sign_inf(self.is_negative() ^ other.is_negative()));
            }
            _ => {}
        }
        if self.is_zero() || other.is_zero() {
            // 0 * Inf handled above; finite zero: dscale is the sum.
            let dscale = (i32::from(self.dscale()) + i32::from(other.dscale()))
                .clamp(0, i16::MAX as i32) as i16;
            let scale = self.scale() + other.scale();
            return Ok(Decimal::Small {
                coeff: 0,
                scale,
                dscale,
            });
        }
        // i128 fast path: a checked product that fits stays exact
        // in-register (scale/dscale are the operand sums, as in the
        // limb path); overflow declines to `mul_mag` below.
        if let (Some(ac), Some(bc)) = (self.i128_fast_coeff(), other.i128_fast_coeff()) {
            if let Some(prod) = ac.checked_mul(bc) {
                let scale = self
                    .scale()
                    .checked_add(other.scale())
                    .ok_or_else(overflow_err)?;
                let dscale_sum = i64::from(self.dscale()) + i64::from(other.dscale());
                if dscale_sum > i64::from(i16::MAX) {
                    return Err(overflow_err());
                }
                return Ok(decimal_from_i128_scales(prod, scale, dscale_sum as i16));
            }
        }
        let est_digits = self.coeff_digits() + other.coeff_digits();
        if est_digits > MAX_COEFF_DIGITS {
            return Err(Error::Overflow("numeric field overflow".into()));
        }
        let a = self.parts();
        let b = other.parts();
        let mag = mul_mag(&a.mag, &b.mag);
        let scale = a.scale.checked_add(b.scale).ok_or_else(overflow_err)?;
        let dscale_sum = i64::from(a.dscale) + i64::from(b.dscale);
        if dscale_sum > i64::from(i16::MAX) {
            return Err(overflow_err());
        }
        Ok(from_parts(a.neg ^ b.neg, mag, scale, dscale_sum as i16))
    }

    /// `self / other` with the PostgreSQL `select_div_scale` result
    /// scale (at least 16 significant digits, at least either
    /// operand's dscale; §8.3 D15). Division by zero is `22012`.
    pub fn div(&self, other: &Decimal) -> Result<Decimal> {
        match (self, other) {
            (Decimal::Nan, _) | (_, Decimal::Nan) => return Ok(Decimal::Nan),
            (Decimal::PosInf, Decimal::PosInf) | (Decimal::NegInf, Decimal::NegInf) => {
                return Ok(Decimal::Nan)
            }
            (Decimal::PosInf, _) | (Decimal::NegInf, _) => {
                if other.is_zero() {
                    return Err(Error::DivisionByZero);
                }
                return Ok(sign_inf(self.is_negative() ^ other.is_negative()));
            }
            (_, Decimal::PosInf) | (_, Decimal::NegInf) => return Ok(Decimal::zero(0)),
            _ => {}
        }
        if other.is_zero() {
            return Err(Error::DivisionByZero);
        }
        let rscale = select_div_scale(self, other);
        if self.is_zero() {
            return Ok(Decimal::zero(rscale as i16));
        }
        // i128 fast path: the PG-rounded quotient at `rscale` from
        // unsigned i128 magnitudes (2*r >= den rounds up, computed
        // as r >= den - r to avoid u128 overflow). Anything that
        // does not fit declines to the limb kernel below.
        if let (Some(ac), Some(bc)) = (self.i128_fast_coeff(), other.i128_fast_coeff()) {
            let fast: Option<Decimal> = (|| {
                let shift = i64::from(other.scale()) - i64::from(self.scale()) + i64::from(rscale);
                let (num, den) = if shift >= 0 {
                    (
                        ac.unsigned_abs()
                            .checked_mul(pow10_u128(i32::try_from(shift).ok()?)?)?,
                        bc.unsigned_abs(),
                    )
                } else {
                    (
                        ac.unsigned_abs(),
                        bc.unsigned_abs()
                            .checked_mul(pow10_u128(i32::try_from(-shift).ok()?)?)?,
                    )
                };
                if den == 0 {
                    return None;
                }
                let mut q = num / den;
                let r = num % den;
                if r >= den - r {
                    q = q.checked_add(1)?;
                }
                let coeff = signed_i128_from_mag(q, (ac < 0) ^ (bc < 0))?;
                Some(decimal_from_i128_scales(coeff, rscale, rscale as i16))
            })();
            if let Some(d) = fast {
                return Ok(d);
            }
        }
        let a = self.parts();
        let b = other.parts();
        // quotient coeff Q = round( A * 10^(b.scale - a.scale + rscale) / B )
        let shift = i64::from(b.scale) - i64::from(a.scale) + i64::from(rscale);
        let (num, den) = if shift >= 0 {
            (mul_pow10_mag(&a.mag, shift as u64), b.mag.clone())
        } else {
            (a.mag.clone(), mul_pow10_mag(&b.mag, (-shift) as u64))
        };
        if mag_digits_from_limbs(&num).len() > MAX_COEFF_DIGITS {
            return Err(overflow_err());
        }
        let (q, r) = divmod_mag(&num, &den);
        // Round half away from zero: 2*r >= den rounds up (magnitude).
        let twice_r = add_mag(&r, &r);
        let q = if cmp_mag(&twice_r, &den) != Ordering::Less {
            add_small_mag(&q, 1)
        } else {
            q
        };
        Ok(from_parts(a.neg ^ b.neg, q, rscale, rscale as i16))
    }

    /// `self % other`: truncating remainder, sign of the dividend,
    /// scale = max operand scale, dscale = max operand dscale.
    pub fn rem(&self, other: &Decimal) -> Result<Decimal> {
        match (self, other) {
            (Decimal::Nan, _) | (_, Decimal::Nan) => return Ok(Decimal::Nan),
            (Decimal::PosInf, _) | (Decimal::NegInf, _) => return Ok(Decimal::Nan),
            (_, Decimal::PosInf) | (_, Decimal::NegInf) => return Ok(self.clone()),
            _ => {}
        }
        if other.is_zero() {
            return Err(Error::DivisionByZero);
        }
        if self.is_zero() {
            return Ok(self.clone());
        }
        // i128 fast path: truncating remainder of the aligned
        // magnitudes, sign of the dividend (matching the limb path).
        if let (Some(ac), Some(bc)) = (self.i128_fast_coeff(), other.i128_fast_coeff()) {
            let fast: Option<Decimal> = (|| {
                let scale = self.scale().max(other.scale());
                let am = ac
                    .unsigned_abs()
                    .checked_mul(pow10_u128(scale - self.scale())?)?;
                let bm = bc
                    .unsigned_abs()
                    .checked_mul(pow10_u128(scale - other.scale())?)?;
                if bm == 0 {
                    return None;
                }
                let coeff = signed_i128_from_mag(am % bm, ac < 0)?;
                Some(decimal_from_i128_scales(
                    coeff,
                    scale,
                    self.dscale().max(other.dscale()),
                ))
            })();
            if let Some(d) = fast {
                return Ok(d);
            }
        }
        let a = self.parts();
        let b = other.parts();
        let scale = a.scale.max(b.scale);
        let am = align_mag(&a.mag, a.scale, scale);
        let bm = align_mag(&b.mag, b.scale, scale);
        let (q, r) = divmod_mag(&am, &bm);
        let _ = q;
        let dscale = a.dscale.max(b.dscale);
        Ok(from_parts(a.neg, r, scale, dscale))
    }

    // ------------------------------------------------------------------
    // Canonical key (grouping/hashing, §11.3)
    // ------------------------------------------------------------------

    /// Value-canonical key: `1.0` and `1.00` produce the same key;
    /// zero is unsigned; specials are fixed tags. Consistent with
    /// `PartialEq` (compare by value).
    pub fn canonical_key(&self) -> String {
        match self {
            Decimal::Nan => return "N".to_string(),
            Decimal::PosInf => return "P".to_string(),
            Decimal::NegInf => return "M".to_string(),
            _ => {}
        }
        if self.is_zero() {
            return "0".to_string();
        }
        let p = self.parts();
        let mut digits = mag_digit_bytes(&p.mag);
        let mut scale = p.scale;
        while digits.last() == Some(&b'0') {
            digits.pop();
            scale -= 1;
        }
        let mut out = String::with_capacity(digits.len() + 16);
        out.push(if p.neg { '-' } else { '+' });
        out.push_str(std::str::from_utf8(&digits).unwrap_or(""));
        out.push('@');
        out.push_str(&scale.to_string());
        out
    }

    // ------------------------------------------------------------------
    // Variable-tier storage record (design §6.3, task N6)
    // ------------------------------------------------------------------

    /// Encode this value as an on-disk record for the variable numeric
    /// tier's blob file (design §6.3):
    ///
    /// ```text
    /// [kind u8][scale i32 LE][dscale i16 LE][neg u8]
    /// [limb_count u32 LE][limbs base-1e9 LE u32 ...]
    /// ```
    ///
    /// `kind` is 1 (finite), 2 (NaN), 3 (+Inf) or 4 (-Inf); kind 0
    /// (NULL) is reserved and never written (the offsets file carries
    /// NULL as a zero-length span). Specials carry no payload. Finite
    /// values keep their exact scale/display-scale and base-1e9
    /// magnitude so a round-trip preserves value *and* dscale.
    pub fn to_var_blob(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Decimal::Nan => {
                out.push(2);
                return out;
            }
            Decimal::PosInf => {
                out.push(3);
                return out;
            }
            Decimal::NegInf => {
                out.push(4);
                return out;
            }
            _ => {}
        }
        let p = self.parts();
        out.push(1);
        out.extend_from_slice(&p.scale.to_le_bytes());
        out.extend_from_slice(&p.dscale.to_le_bytes());
        out.push(u8::from(p.neg));
        out.extend_from_slice(&(p.mag.len() as u32).to_le_bytes());
        for limb in &p.mag {
            out.extend_from_slice(&limb.to_le_bytes());
        }
        out
    }

    /// Decode a variable-tier blob record written by
    /// [`Decimal::to_var_blob`]. Rejects malformed/truncated records
    /// (including an unknown kind) with a `22P02`-class type error.
    pub fn from_var_blob(bytes: &[u8]) -> Result<Decimal> {
        let bad = || Error::TypeError("invalid variable numeric record".to_string());
        let kind = *bytes.first().ok_or_else(bad)?;
        match kind {
            2 => Ok(Decimal::Nan),
            3 => Ok(Decimal::PosInf),
            4 => Ok(Decimal::NegInf),
            1 => {
                if bytes.len() < 12 {
                    return Err(bad());
                }
                let scale = i32::from_le_bytes(bytes[1..5].try_into().unwrap());
                let dscale = i16::from_le_bytes(bytes[5..7].try_into().unwrap());
                let neg = bytes[7] != 0;
                let count = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
                if count > (bytes.len() - 12) / 4 {
                    return Err(bad());
                }
                let mut mag = Vec::with_capacity(count);
                for i in 0..count {
                    let at = 12 + i * 4;
                    mag.push(u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()));
                }
                Ok(from_parts(neg, mag, scale, dscale))
            }
            _ => Err(bad()),
        }
    }

    /// Exact byte length of the canonical record starting at `bytes[0]`,
    /// or `None` for an unknown/truncated header. A variable-tier span
    /// whose length differs from this value is a torn/corrupt record,
    /// not NULL (NULL is a zero-length span, design §5.4). Used by the
    /// storage reader to reject damage before any row is decoded.
    pub(crate) fn var_blob_record_len(bytes: &[u8]) -> Option<usize> {
        let kind = *bytes.first()?;
        match kind {
            2..=4 => Some(1),
            1 => {
                let header: [u8; 12] = bytes.get(..12)?.try_into().ok()?;
                let limbs = u32::from_le_bytes(header[8..12].try_into().ok()?) as usize;
                let len = 12usize.checked_add(limbs.checked_mul(4)?)?;
                (bytes.len() >= len).then_some(len)
            }
            _ => None,
        }
    }

    // ------------------------------------------------------------------
    // PostgreSQL binary format (§12.3)
    // ------------------------------------------------------------------

    /// PG `numeric_send` format: `ndigits u16 BE`, `weight i16 BE`,
    /// `sign u16 BE` (0x0000 +, 0x4000 −, 0xC000 NaN, 0xD000 +Inf,
    /// 0xF000 −Inf), `dscale u16 BE`, then base-10000 digits `i16 BE`
    /// (PostgreSQL's `NBASE = 10000`; each group holds four decimal
    /// digits and is in `0..10000`). Trailing zero groups are stripped
    /// exactly as PG's `strip_var` (zero itself sends `ndigits = 0`).
    pub fn to_pg_binary(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(16);
        match self {
            Decimal::Nan => {
                out.extend_from_slice(&0u16.to_be_bytes());
                out.extend_from_slice(&0i16.to_be_bytes());
                out.extend_from_slice(&0xC000u16.to_be_bytes());
                out.extend_from_slice(&0u16.to_be_bytes());
                return out;
            }
            Decimal::PosInf | Decimal::NegInf => {
                out.extend_from_slice(&0u16.to_be_bytes());
                out.extend_from_slice(&0i16.to_be_bytes());
                let sign = if matches!(self, Decimal::PosInf) {
                    0xD000u16
                } else {
                    0xF000u16
                };
                out.extend_from_slice(&sign.to_be_bytes());
                out.extend_from_slice(&0u16.to_be_bytes());
                return out;
            }
            _ => {}
        }
        let p = self.parts();
        let dscale = p.dscale.max(0) as u16;
        if p.mag.is_empty() {
            out.extend_from_slice(&0u16.to_be_bytes()); // ndigits
            out.extend_from_slice(&0i16.to_be_bytes()); // weight
            out.extend_from_slice(&0u16.to_be_bytes()); // sign +
            out.extend_from_slice(&dscale.to_be_bytes());
            return out;
        }
        let bytes = mag_digit_bytes(&p.mag);
        let digits = std::str::from_utf8(&bytes).unwrap_or("0");
        let before = digits.len() as i64 - i64::from(p.scale); // digits before point (may be <= 0)
                                                               // Integer part string and fractional part string.
        let (int_part, frac_part): (String, String) = if before <= 0 {
            (
                "0".to_string(),
                format!("{}{digits}", "0".repeat((-before) as usize)),
            )
        } else if (before as usize) >= digits.len() {
            (
                format!("{digits}{}", "0".repeat(before as usize - digits.len())),
                String::new(),
            )
        } else {
            let b = before as usize;
            (digits[..b].to_string(), digits[b..].to_string())
        };
        // Base-10000 groups (PostgreSQL NBASE = 10000, four decimal
        // digits per 16-bit group).
        let mut groups: Vec<u16> = Vec::new();
        let int_bytes = int_part.as_bytes();
        let first_len = int_bytes.len() % 4;
        let mut idx = 0usize;
        if first_len > 0 {
            groups.push(parse_group(&int_bytes[..first_len]));
            idx = first_len;
        }
        while idx < int_bytes.len() {
            groups.push(parse_group(&int_bytes[idx..idx + 4]));
            idx += 4;
        }
        let int_groups = groups.len() as i64;
        let frac_bytes = frac_part.as_bytes();
        let mut fi = 0usize;
        while fi < frac_bytes.len() {
            let end = (fi + 4).min(frac_bytes.len());
            let mut chunk = frac_bytes[fi..end].to_vec();
            while chunk.len() < 4 {
                chunk.push(b'0');
            }
            groups.push(parse_group(&chunk));
            fi = end;
        }
        // Strip trailing zero groups (PG strip_var), keeping weight.
        let mut ndigits = groups.len();
        while ndigits > 0 && groups[ndigits - 1] == 0 {
            ndigits -= 1;
        }
        // Strip leading zero groups too (PG's weight points at the
        // first non-zero group, e.g. 0.00123 → digits [1, 230],
        // weight -1), adjusting the weight down by the count removed.
        let mut first = 0usize;
        while first < ndigits && groups[first] == 0 {
            first += 1;
        }
        let weight: i64 = if ndigits == 0 {
            0
        } else {
            int_groups - 1 - first as i64
        };
        let sign: u16 = if p.neg { 0x4000 } else { 0x0000 };
        out.extend_from_slice(&((ndigits - first) as u16).to_be_bytes());
        out.extend_from_slice(&(weight as i16).to_be_bytes());
        out.extend_from_slice(&sign.to_be_bytes());
        out.extend_from_slice(&dscale.to_be_bytes());
        for &g in &groups[first..ndigits] {
            out.extend_from_slice(&g.to_be_bytes());
        }
        out
    }

    /// Inverse of [`Decimal::to_pg_binary`], following PG
    /// `numeric_recv` validation (sign set, dscale mask, digit
    /// range, exact length). Finite values truncated to the header
    /// dscale (PG `trunc_var` in recv) — our parser preserves the
    /// digit scale implied by the groups.
    pub fn from_pg_binary(bytes: &[u8]) -> Result<Decimal> {
        let bad = |msg: &str| {
            Error::TypeError(format!("invalid binary representation of numeric: {msg}"))
        };
        if bytes.len() < 8 {
            return Err(bad("truncated header"));
        }
        let rd16 = |i: usize| u16::from_be_bytes([bytes[i], bytes[i + 1]]);
        let ndigits = usize::from(rd16(0));
        let weight = i16::from_be_bytes([bytes[2], bytes[3]]) as i64;
        let sign = rd16(4);
        let dscale_raw = rd16(6);
        if dscale_raw & 0xC000 != 0 {
            return Err(bad("invalid scale"));
        }
        if bytes.len() != 8 + ndigits * 2 {
            return Err(bad("length mismatch"));
        }
        match sign {
            0xC000 => return Ok(Decimal::Nan),
            0xD000 => return Ok(Decimal::PosInf),
            0xF000 => return Ok(Decimal::NegInf),
            0x0000 | 0x4000 => {}
            _ => return Err(bad("invalid sign")),
        }
        let mut groups: Vec<u16> = Vec::with_capacity(ndigits);
        for i in 0..ndigits {
            let g = rd16(8 + i * 2);
            if g >= 10000 {
                return Err(bad("digit out of range"));
            }
            groups.push(g);
        }
        let dscale = dscale_raw as i16;
        if ndigits == 0 {
            return Ok(Decimal::zero(dscale));
        }
        // Integer groups are indices 0..weight (weight+1 of them) when
        // weight >= 0; pad with zero groups when the sender stripped
        // trailing integer zero groups (ndigits <= weight occurs when
        // trailing groups were stripped: value = first group followed
        // by `weight` zero groups).
        let int_groups_total = (weight + 1).max(0) as usize;
        let mut digits: Vec<u8> = Vec::new();
        let total_groups = int_groups_total.max(ndigits);
        for (gi, &g) in groups.iter().enumerate() {
            if gi == 0 {
                let s = g.to_string();
                digits.extend_from_slice(s.as_bytes());
            } else {
                digits.extend_from_slice(format!("{g:04}").as_bytes());
            }
        }
        for _ in ndigits..total_groups {
            digits.extend_from_slice(b"0000");
        }
        // Fractional decimal digits: 4 per group past the integer
        // groups (weight+1 of them, signed so stripped leading
        // fraction groups under a negative weight still count:
        // weight -4 with one present group → scale 16).
        let scale = (4 * (total_groups as i64 - (weight + 1))) as i32;
        // Truncate digits beyond dscale like PG recv (trunc_var keeps
        // value digits but display scale is the header dscale; digits
        // past dscale are dropped toward zero).
        let (digits, scale) = if scale > i32::from(dscale) {
            let drop = (scale - i32::from(dscale)) as usize;
            if digits.len() <= drop {
                (Vec::new(), i32::from(dscale))
            } else {
                (digits[..digits.len() - drop].to_vec(), i32::from(dscale))
            }
        } else {
            (digits, scale)
        };
        let mag = limbs_from_digit_bytes(&strip_leading_zeros_bytes(&digits));
        Ok(from_parts(sign == 0x4000, mag, scale, dscale))
    }
}

/// A fixed-tier column coefficient (§5.3): `F8` for precision ≤ 18
/// (`i64`, 8 B/row), `F16` for 19..=38 (`i128`, 16 B/row).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FixedCoeff {
    /// 8-byte tier coefficient.
    F8(i64),
    /// 16-byte tier coefficient.
    F16(i128),
}

fn overflow_err() -> Error {
    Error::Overflow("numeric field overflow".into())
}

fn sign_inf(neg: bool) -> Decimal {
    if neg {
        Decimal::NegInf
    } else {
        Decimal::PosInf
    }
}

struct Parts {
    neg: bool,
    mag: Vec<u32>,
    scale: i32,
    dscale: i16,
}

/// Build the smallest-tier `Decimal` from magnitude parts (zero is
/// always unsigned `Small`).
fn from_parts(neg: bool, mag: Vec<u32>, scale: i32, dscale: i16) -> Decimal {
    let mag = trim_mag(mag);
    if mag.is_empty() {
        return Decimal::Small {
            coeff: 0,
            scale,
            dscale,
        };
    }
    match limbs_to_i128(&mag) {
        Some(v128) => {
            let v = if neg { -v128 } else { v128 };
            match i64::try_from(v) {
                Ok(c) => Decimal::Small {
                    coeff: c,
                    scale,
                    dscale,
                },
                Err(_) => Decimal::Wide {
                    coeff: v,
                    scale,
                    dscale,
                },
            }
        }
        None => Decimal::Big {
            neg,
            coeff: mag,
            scale,
            dscale,
        },
    }
}

/// `10^exp` in i128 (`None` on overflow or a negative exponent).
fn pow10_i128(exp: i32) -> Option<i128> {
    if exp < 0 {
        return None;
    }
    let mut v: i128 = 1;
    for _ in 0..exp {
        v = v.checked_mul(10)?;
    }
    Some(v)
}

/// `10^exp` in u128 (`None` on overflow or a negative exponent).
fn pow10_u128(exp: i32) -> Option<u128> {
    if exp < 0 {
        return None;
    }
    let mut v: u128 = 1;
    for _ in 0..exp {
        v = v.checked_mul(10)?;
    }
    Some(v)
}

/// Smallest-tier `Decimal` from a signed i128 coefficient at the
/// given scales (zero is unsigned `Small`, as in `from_parts`).
fn decimal_from_i128_scales(coeff: i128, scale: i32, dscale: i16) -> Decimal {
    match i64::try_from(coeff) {
        Ok(c) => Decimal::Small {
            coeff: c,
            scale,
            dscale,
        },
        Err(_) => Decimal::Wide {
            coeff,
            scale,
            dscale,
        },
    }
}

/// Signed i128 from an unsigned magnitude (`None` when it exceeds
/// the i128 range on its side).
fn signed_i128_from_mag(mag: u128, neg: bool) -> Option<i128> {
    if neg {
        if mag == (1u128 << 127) {
            Some(i128::MIN)
        } else {
            i128::try_from(mag).ok().map(|v| -v)
        }
    } else {
        i128::try_from(mag).ok()
    }
}

fn digit_count_u128(mut v: u128) -> usize {
    if v == 0 {
        return 0;
    }
    let mut n = 0;
    while v > 0 {
        n += 1;
        v /= 10;
    }
    n
}

// ---------------------------------------------------------------------------
// Magnitude arithmetic on base-1e9 little-endian limbs
// ---------------------------------------------------------------------------

const LIMB_BASE: u64 = 1_000_000_000;

fn trim_mag(mut mag: Vec<u32>) -> Vec<u32> {
    while matches!(mag.last(), Some(0)) {
        mag.pop();
    }
    mag
}

fn mag_from_u128(mut v: u128) -> Vec<u32> {
    let mut out = Vec::new();
    while v > 0 {
        out.push((v % LIMB_BASE as u128) as u32);
        v /= LIMB_BASE as u128;
    }
    out
}

fn limbs_to_u128(mag: &[u32]) -> Option<u128> {
    let mut v: u128 = 0;
    for &limb in mag.iter().rev() {
        v = v
            .checked_mul(LIMB_BASE as u128)?
            .checked_add(u128::from(limb))?;
    }
    Some(v)
}

fn limbs_to_i128(mag: &[u32]) -> Option<i128> {
    let mut v: i128 = 0;
    for &limb in mag.iter().rev() {
        v = v
            .checked_mul(LIMB_BASE as i128)?
            .checked_add(i128::from(limb))?;
    }
    Some(v)
}

fn cmp_mag(a: &[u32], b: &[u32]) -> Ordering {
    if a.len() != b.len() {
        return a.len().cmp(&b.len());
    }
    for i in (0..a.len()).rev() {
        if a[i] != b[i] {
            return a[i].cmp(&b[i]);
        }
    }
    Ordering::Equal
}

fn add_mag(a: &[u32], b: &[u32]) -> Vec<u32> {
    let mut out = Vec::with_capacity(a.len().max(b.len()) + 1);
    let mut carry: u64 = 0;
    for i in 0..a.len().max(b.len()) {
        let s = u64::from(*a.get(i).unwrap_or(&0)) + u64::from(*b.get(i).unwrap_or(&0)) + carry;
        out.push((s % LIMB_BASE) as u32);
        carry = s / LIMB_BASE;
    }
    if carry > 0 {
        out.push(carry as u32);
    }
    trim_mag(out)
}

/// `a - b` (requires `a >= b`).
fn sub_mag(a: &[u32], b: &[u32]) -> Vec<u32> {
    let mut out = Vec::with_capacity(a.len());
    let mut borrow: i64 = 0;
    for (i, &av) in a.iter().enumerate() {
        let mut d = i64::from(av) - i64::from(*b.get(i).unwrap_or(&0)) - borrow;
        if d < 0 {
            d += LIMB_BASE as i64;
            borrow = 1;
        } else {
            borrow = 0;
        }
        out.push(d as u32);
    }
    trim_mag(out)
}

fn mul_mag(a: &[u32], b: &[u32]) -> Vec<u32> {
    if a.is_empty() || b.is_empty() {
        return Vec::new();
    }
    let mut out = vec![0u32; a.len() + b.len()];
    for (i, &x) in a.iter().enumerate() {
        let mut carry: u64 = 0;
        for (j, &y) in b.iter().enumerate() {
            let cur = u64::from(out[i + j]) + u64::from(x) * u64::from(y) + carry;
            out[i + j] = (cur % LIMB_BASE) as u32;
            carry = cur / LIMB_BASE;
        }
        let mut k = i + b.len();
        while carry > 0 {
            let cur = u64::from(out[k]) + carry;
            out[k] = (cur % LIMB_BASE) as u32;
            carry = cur / LIMB_BASE;
            k += 1;
        }
    }
    trim_mag(out)
}

fn mul_small_mag(a: &[u32], m: u32) -> Vec<u32> {
    if a.is_empty() || m == 0 {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(a.len() + 1);
    let mut carry: u64 = 0;
    for &limb in a {
        let cur = u64::from(limb) * u64::from(m) + carry;
        out.push((cur % LIMB_BASE) as u32);
        carry = cur / LIMB_BASE;
    }
    while carry > 0 {
        out.push((carry % LIMB_BASE) as u32);
        carry /= LIMB_BASE;
    }
    trim_mag(out)
}

fn add_small_mag(a: &[u32], v: u32) -> Vec<u32> {
    let mut out = a.to_vec();
    let mut carry = u64::from(v);
    let mut i = 0;
    while carry > 0 {
        if i == out.len() {
            out.push(0);
        }
        let cur = u64::from(out[i]) + carry;
        out[i] = (cur % LIMB_BASE) as u32;
        carry = cur / LIMB_BASE;
        i += 1;
    }
    trim_mag(out)
}

fn mul_pow10_mag(a: &[u32], mut k: u64) -> Vec<u32> {
    let mut out = a.to_vec();
    while k >= 9 {
        out = mul_small_mag(&out, 1_000_000_000);
        k -= 9;
    }
    if k > 0 {
        out = mul_small_mag(&out, 10u32.pow(k as u32));
    }
    out
}

/// Multiply magnitude `a` (at `from_scale`) to `to_scale` (>= from).
fn align_mag(a: &[u32], from_scale: i32, to_scale: i32) -> Vec<u32> {
    if to_scale > from_scale {
        mul_pow10_mag(a, (to_scale - from_scale) as u64)
    } else {
        a.to_vec()
    }
}

/// Rescale a magnitude from `from_scale` to `target_scale`, rounding
/// half-away (magnitude half-up) or truncating per `half_away`.
fn shift_mag_scale(mag: &[u32], from_scale: i32, target_scale: i32, half_away: bool) -> Vec<u32> {
    if mag.is_empty() {
        return Vec::new();
    }
    if target_scale >= from_scale {
        return mul_pow10_mag(mag, (target_scale - from_scale) as u64);
    }
    let drop = (from_scale - target_scale) as usize;
    let digits = mag_digit_bytes(mag);
    round_mag_digits_to_limbs(&digits, drop, half_away)
}

fn round_mag_digits_to_limbs(digits: &[u8], drop: usize, half_away: bool) -> Vec<u32> {
    let kept = round_mag_digits(digits, drop, half_away);
    limbs_from_digit_bytes(&strip_leading_zeros_bytes(&kept))
}

/// Round a magnitude digit string (ASCII, no leading zeros unless
/// empty) by dropping `drop` digits from the right; half-away mode
/// increments when the dropped part is >= half a unit.
fn round_mag_digits(digits: &[u8], drop: usize, half_away: bool) -> Vec<u8> {
    if drop == 0 {
        return digits.to_vec();
    }
    if drop >= digits.len() {
        if !half_away {
            return Vec::new();
        }
        if drop > digits.len() {
            // Magnitude is < 10^len <= 10^(drop-1), strictly below the
            // half-way point 5 * 10^(drop-1): never rounds up.
            return Vec::new();
        }
        // drop == len: rounds up iff the value is at least half of
        // 10^len, i.e. iff its most significant digit is >= 5
        // (exactly 500..0 rounds up under half-away).
        let first = digits[0];
        return if first >= b'5' {
            b"1".to_vec()
        } else {
            Vec::new()
        };
    }
    let keep = digits.len() - drop;
    let mut out = digits[..keep].to_vec();
    if half_away && digits[keep] >= b'5' {
        // Increment the kept digit string.
        let mut i = out.len();
        loop {
            if i == 0 {
                out.insert(0, b'1');
                break;
            }
            i -= 1;
            if out[i] == b'9' {
                out[i] = b'0';
            } else {
                out[i] += 1;
                break;
            }
        }
    }
    out
}

fn mag_digit_bytes(mag: &[u32]) -> Vec<u8> {
    if mag.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(mag.len() * 9);
    for (idx, &limb) in mag.iter().enumerate().rev() {
        if idx == mag.len() - 1 {
            out.extend_from_slice(limb.to_string().as_bytes());
        } else {
            out.extend_from_slice(format!("{limb:09}").as_bytes());
        }
    }
    out
}

fn mag_digits_from_limbs(mag: &[u32]) -> Vec<u8> {
    mag_digit_bytes(mag)
}

fn limbs_from_digit_bytes(digits: &[u8]) -> Vec<u32> {
    if digits.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(digits.len().div_ceil(9));
    let mut end = digits.len();
    while end > 0 {
        let start = end.saturating_sub(9);
        let mut v: u32 = 0;
        for &d in &digits[start..end] {
            v = v * 10 + u32::from(d - b'0');
        }
        out.push(v);
        end = start;
    }
    trim_mag(out)
}

fn strip_leading_zeros_bytes(digits: &[u8]) -> Vec<u8> {
    let first = digits.iter().position(|&d| d != b'0');
    match first {
        Some(p) => digits[p..].to_vec(),
        None => Vec::new(),
    }
}

fn parse_group(bytes: &[u8]) -> u16 {
    let mut v: u16 = 0;
    for &b in bytes {
        v = v * 10 + u16::from(b - b'0');
    }
    v
}

/// Schoolbook `divmod` on magnitudes via decimal long division
/// (base-10 digits). Sizes here are expression-scale (≤ a few
/// hundred digits in practice; PG-maxima inputs are guarded by
/// callers), so clarity wins over Knuth D.
fn divmod_mag(a: &[u32], b: &[u32]) -> (Vec<u32>, Vec<u32>) {
    if cmp_mag(a, b) == Ordering::Less {
        return (Vec::new(), a.to_vec());
    }
    let a_digits = mag_digit_bytes(a);
    let b_digits = mag_digit_bytes(b);
    // Precompute divisor multiples 1..=9 as digit strings.
    let mut multiples: Vec<Vec<u8>> = Vec::with_capacity(10);
    multiples.push(Vec::new());
    for m in 1..=9u8 {
        multiples.push(mul_small_digits(&b_digits, m));
    }
    let mut quotient: Vec<u8> = Vec::with_capacity(a_digits.len());
    let mut rem: Vec<u8> = Vec::new(); // MSD-first, no leading zeros
    for &d in &a_digits {
        if !rem.is_empty() || d != b'0' {
            rem.push(d);
        }
        let mut qd = 0u8;
        for cand in (1..=9u8).rev() {
            if cmp_digits(&multiples[cand as usize], &rem) != Ordering::Greater {
                qd = cand;
                break;
            }
        }
        if qd > 0 {
            rem = sub_digits(&rem, &multiples[qd as usize]);
        }
        quotient.push(b'0' + qd);
    }
    let q_limbs = limbs_from_digit_bytes(&strip_leading_zeros_bytes(&quotient));
    let r_limbs = limbs_from_digit_bytes(&rem);
    (q_limbs, r_limbs)
}

fn cmp_digits(a: &[u8], b: &[u8]) -> Ordering {
    let a = strip_zero_digits(a);
    let b = strip_zero_digits(b);
    if a.len() != b.len() {
        return a.len().cmp(&b.len());
    }
    a.cmp(b)
}

fn strip_zero_digits(d: &[u8]) -> &[u8] {
    let mut s = d;
    while s.len() > 1 && s[0] == b'0' {
        s = &s[1..];
    }
    if s.len() == 1 && s[0] == b'0' {
        &[]
    } else {
        s
    }
}

fn mul_small_digits(digits: &[u8], m: u8) -> Vec<u8> {
    if digits.is_empty() || m == 0 {
        return Vec::new();
    }
    let mut out = vec![0u8; digits.len()];
    let mut carry: u32 = 0;
    for i in (0..digits.len()).rev() {
        let cur = u32::from(digits[i] - b'0') * u32::from(m) + carry;
        out[i] = b'0' + (cur % 10) as u8;
        carry = cur / 10;
    }
    while carry > 0 {
        out.insert(0, b'0' + (carry % 10) as u8);
        carry /= 10;
    }
    out
}

/// `a - b` on MSD digit strings (`a >= b`, no leading zeros).
fn sub_digits(a: &[u8], b: &[u8]) -> Vec<u8> {
    let mut out = a.to_vec();
    let mut borrow: i32 = 0;
    let mut bi = b.len();
    for i in (0..a.len()).rev() {
        let bv = if bi > 0 {
            bi -= 1;
            i32::from(b[bi] - b'0')
        } else {
            0
        };
        let mut d = i32::from(a[i] - b'0') - bv - borrow;
        if d < 0 {
            d += 10;
            borrow = 1;
        } else {
            borrow = 0;
        }
        out[i] = b'0' + d as u8;
    }
    strip_leading_zeros_bytes(&out)
}

/// PostgreSQL `select_div_scale` (numeric.c): the result scale that
/// yields at least 16 significant digits and at least either
/// operand's display scale, clamped to `[0, 1000]`. Weights are the
/// base-10000 weights of each operand's most significant digit
/// (PG's `NumericDigit` radix), verified against PostgreSQL 18:
/// `1/3` -> scale 20, `10/3` -> 16, `12345.6789/3` -> 16,
/// `99999999999999.9999/3` -> 4 (see `division_pg_scale`).
fn select_div_scale(a: &Decimal, b: &Decimal) -> i32 {
    fn weight_first(d: &Decimal) -> (i64, u32) {
        if d.is_zero() {
            return (0, 0);
        }
        let digits = d.coeff_digits() as i64;
        let exp10 = digits - i64::from(d.scale()) - 1; // leading digit place
        let weight = exp10.div_euclid(4);
        let r = exp10.rem_euclid(4) as usize; // digits in the first group - 1
                                              // First base-10000 group: (r+1) most significant coeff digits,
                                              // right-padded with zeros when the coefficient is short.
        let p = d.parts();
        let all = mag_digit_bytes(&p.mag);
        let take = r + 1;
        let mut v: u32 = 0;
        for i in 0..take {
            let digit = if i < all.len() { all[i] - b'0' } else { 0 };
            v = v * 10 + u32::from(digit);
        }
        (weight, v)
    }
    let (w1, f1) = weight_first(a);
    let (w2, f2) = weight_first(b);
    let mut qweight = w1 - w2;
    if f1 <= f2 {
        qweight -= 1;
    }
    let mut rscale = 16 - qweight * 4;
    rscale = rscale.max(i64::from(a.dscale())).max(i64::from(b.dscale()));
    rscale = rscale.clamp(0, 1000);
    rscale as i32
}

// ---------------------------------------------------------------------------
// Ordering / equality / hashing (by value)
// ---------------------------------------------------------------------------

fn special_rank(d: &Decimal) -> i32 {
    match d {
        Decimal::Nan => 4,
        Decimal::PosInf => 3,
        Decimal::NegInf => -1,
        _ => 0,
    }
}

fn cmp_finite(a: &Decimal, b: &Decimal) -> Ordering {
    let pa = a.parts();
    let pb = b.parts();
    // Zero has no leading digit to line up, so it is settled first.
    let sign = |neg: bool| {
        if neg {
            Ordering::Less
        } else {
            Ordering::Greater
        }
    };
    match (pa.mag.is_empty(), pb.mag.is_empty()) {
        (true, true) => return Ordering::Equal,
        (true, false) => return sign(pb.neg).reverse(),
        (false, true) => return sign(pa.neg),
        (false, false) => {}
    }
    if pa.neg != pb.neg {
        return if pa.neg {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }
    // Same sign: compare magnitudes via digits-before-point, then
    // digit-by-digit aligned (exact, never via f64).
    let mag_cmp = {
        let ba = (mag_digits_from_limbs(&pa.mag).len() as i64) - i64::from(pa.scale);
        let bb = (mag_digits_from_limbs(&pb.mag).len() as i64) - i64::from(pb.scale);
        if ba != bb {
            ba.cmp(&bb)
        } else {
            let sa = mag_digit_bytes(&pa.mag);
            let sb = mag_digit_bytes(&pb.mag);
            // Align digit strings at the same leading-digit place:
            // pad the shorter on the right with zeros.
            let n = sa.len().max(sb.len());
            let mut ord = Ordering::Equal;
            for i in 0..n {
                let ca = if i < sa.len() { sa[i] } else { b'0' };
                let cb = if i < sb.len() { sb[i] } else { b'0' };
                if ca != cb {
                    ord = ca.cmp(&cb);
                    break;
                }
            }
            ord
        }
    };
    if pa.neg {
        mag_cmp.reverse()
    } else {
        mag_cmp
    }
}

impl PartialEq for Decimal {
    /// By value (PG numeric equality): `1.0 == 1.00`, `NaN == NaN`.
    fn eq(&self, other: &Decimal) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Decimal {}

impl PartialOrd for Decimal {
    fn partial_cmp(&self, other: &Decimal) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Decimal {
    /// PostgreSQL numeric ordering: `NaN` greatest, then
    /// `+Infinity`, finite by exact value, then `-Infinity`.
    fn cmp(&self, other: &Decimal) -> Ordering {
        let (ra, rb) = (special_rank(self), special_rank(other));
        if ra != rb {
            return ra.cmp(&rb);
        }
        if ra != 0 {
            return Ordering::Equal;
        }
        cmp_finite(self, other)
    }
}

impl Hash for Decimal {
    /// Hashes the canonical key so equal values hash equally.
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.canonical_key().hash(state);
    }
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_display_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s: &str) -> Decimal {
        Decimal::parse(s).expect("parse")
    }

    #[test]
    fn parse_and_display() {
        for (input, shown) in [
            ("0", "0"),
            ("-0", "0"),
            ("0.00", "0.00"),
            ("-0.00", "0.00"),
            ("1.5", "1.5"),
            ("1.50", "1.50"),
            ("00012.3400", "12.3400"),
            (".5", "0.5"),
            ("5.", "5"),
            ("+42", "42"),
            ("1e3", "1000"),
            ("1.20e3", "1200"),
            ("1.20e1", "12.0"),
            ("120e-2", "1.20"),
            ("1.5e-3", "0.0015"),
            (
                "123456789012345678901234567890",
                "123456789012345678901234567890",
            ),
            ("0.1", "0.1"),
            ("  2.5  ", "2.5"),
            ("1_000.25", "1000.25"),
        ] {
            assert_eq!(d(input).to_display_string(), shown, "input {input:?}");
        }
        assert_eq!(d("NaN"), Decimal::Nan);
        assert_eq!(d("-nan").to_display_string(), "NaN");
        assert_eq!(d("Infinity"), Decimal::PosInf);
        assert_eq!(d("-Infinity"), Decimal::NegInf);
        assert_eq!(d("+inf"), Decimal::PosInf);
        for bad in [
            "", "abc", "1.2.3", "e5", ".", "1e", "--1", "1__0", "_1", "1_", "0x10",
        ] {
            assert!(Decimal::parse(bad).is_err(), "{bad:?} must be rejected");
        }
    }

    #[test]
    fn equality_by_value_and_ordering() {
        assert_eq!(d("1.0"), d("1.00"));
        assert_eq!(d("1E2"), d("100.0"));
        assert_eq!(d("0.00"), Decimal::zero(0));
        assert!(d("-5") < d("3"));
        assert!(d("0.00123") < d("0.002"));
        assert!(d("123456789012345678901234567890") > d("123456789012345678901234567889"));
        assert!(Decimal::Nan > d("999999999999999999"));
        assert!(Decimal::PosInf < Decimal::Nan);
        assert!(Decimal::NegInf < d("-999"));
        assert!(d("-999") > Decimal::NegInf);
        assert_eq!(Decimal::Nan, Decimal::Nan);
        // canonical keys agree with equality
        assert_eq!(d("1.0").canonical_key(), d("1.00").canonical_key());
        assert_eq!(d("0.00").canonical_key(), d("-0").canonical_key());
        assert_ne!(d("1.0").canonical_key(), d("1.01").canonical_key());
    }

    #[test]
    fn arithmetic_exact() {
        // 0.1 + 0.2 exactness (cast-created values, §15 N3 proving test).
        assert_eq!(d("0.1").add(&d("0.2")).unwrap().to_display_string(), "0.3");
        assert_eq!(
            d("1.50").add(&d("2.250")).unwrap().to_display_string(),
            "3.750"
        );
        assert_eq!(d("5").sub(&d("7.5")).unwrap().to_display_string(), "-2.5");
        assert_eq!(d("1.1").mul(&d("1.1")).unwrap().to_display_string(), "1.21");
        assert_eq!(d("-2").mul(&d("-3")).unwrap().to_display_string(), "6");
        assert_eq!(
            d("123456789")
                .mul(&d("987654321"))
                .unwrap()
                .to_display_string(),
            "121932631112635269"
        );
        assert_eq!(d("10").rem(&d("3")).unwrap().to_display_string(), "1");
        assert_eq!(d("-10").rem(&d("3")).unwrap().to_display_string(), "-1");
        assert_eq!(d("10.5").rem(&d("3")).unwrap().to_display_string(), "1.5");
        assert_eq!(d("10").rem(&d("-3")).unwrap().to_display_string(), "1");
        // Big tier promotion.
        let big = d("99999999999999999999999999999999999999")
            .add(&d("1"))
            .unwrap();
        assert_eq!(
            big.to_display_string(),
            "100000000000000000000000000000000000000"
        );
        let over = Decimal::from_i128(i128::MAX)
            .add(&Decimal::from_i64(1))
            .unwrap();
        assert_eq!(
            over.to_display_string(),
            "170141183460469231731687303715884105728"
        );
        assert!(matches!(over, Decimal::Big { .. }));
        // Specials.
        assert_eq!(d("NaN").add(&d("1")).unwrap(), Decimal::Nan);
        assert_eq!(Decimal::PosInf.add(&Decimal::NegInf).unwrap(), Decimal::Nan);
        assert_eq!(Decimal::PosInf.mul(&d("0")).unwrap(), Decimal::Nan);
        assert_eq!(Decimal::PosInf.mul(&d("-2")).unwrap(), Decimal::NegInf);
        assert_eq!(d("5").div(&d("Infinity")).unwrap().to_display_string(), "0");
    }

    #[test]
    fn i128_fast_paths_match_limb_semantics() {
        // Scale alignment across differing scales, dscale = max.
        assert_eq!(
            d("1.5").add(&d("2.250")).unwrap().to_display_string(),
            "3.750"
        );
        assert_eq!(d("5").sub(&d("7.5")).unwrap().to_display_string(), "-2.5");
        assert_eq!(
            d("1.20e3").add(&d("1")).unwrap().to_display_string(),
            "1201"
        );
        // Multiplication: scale/dscale are the operand sums.
        assert_eq!(
            d("1.10").mul(&d("1.1")).unwrap().to_display_string(),
            "1.210"
        );
        assert_eq!(d("-2.5").mul(&d("4")).unwrap().to_display_string(), "-10.0");
        // Division rounds half away from zero at the PG result scale.
        assert_eq!(
            d("1").div(&d("3")).unwrap().to_display_string(),
            "0.33333333333333333333"
        );
        assert_eq!(
            d("10").div(&d("3")).unwrap().to_display_string(),
            "3.3333333333333333"
        );
        assert_eq!(
            d("-1").div(&d("2")).unwrap().to_display_string(),
            "-0.50000000000000000000"
        );
        // Remainder: truncating, sign of the dividend, aligned scale.
        assert_eq!(d("-10.5").rem(&d("3")).unwrap().to_display_string(), "-1.5");
        assert_eq!(
            d("10").rem(&d("-3.25")).unwrap().to_display_string(),
            "0.25"
        );
        assert_eq!(d("1e2").rem(&d("30")).unwrap().to_display_string(), "10");
        // Overflow of the i128 product declines to the limb kernel,
        // which promotes to the exact `Big` tier (39+ digits).
        let big_prod = d("99999999999999999999")
            .mul(&d("99999999999999999999"))
            .unwrap();
        let want_big = format!("{}8{}1", "9".repeat(19), "0".repeat(19));
        assert_eq!(big_prod.to_display_string(), want_big);
        assert!(matches!(big_prod, Decimal::Big { .. }));
        // Division by zero stays an error on the fast path.
        assert!(d("1").div(&d("0")).is_err());
        assert!(d("1").rem(&d("0")).is_err());
    }

    #[test]
    fn division_pg_scale() {
        // select_div_scale vectors (PG numeric.c): at least 16
        // significant digits, at least either operand dscale.
        let cases: [(&str, &str, &str); 8] = [
            ("3", "3", "1.00000000000000000000"), // qweight -1 -> rscale 20
            ("1", "3", "0.33333333333333333333"), // 20 threes
            ("10", "3", "3.3333333333333333"),    // rscale 16
            ("100", "3", "33.3333333333333333"),  // rscale 16
            ("1.00", "1", "1.00000000000000000000"),
            ("0", "3", "0.00000000000000000000"),
            // Oracle-verified (PostgreSQL 18): 20 significant digits,
            // and a wide-operand case whose scale collapses to 4.
            ("2", "2", "1.00000000000000000000"),
            ("99999999999999.9999", "3", "33333333333333.3333"),
        ];
        for (a, b, want) in cases {
            let got = d(a).div(&d(b)).unwrap().to_display_string();
            assert_eq!(got, want, "{a}/{b}");
        }
        // Operand dscale floor: 1.000 / 0.001 keeps wide scale.
        let q = d("1.000").div(&d("0.001")).unwrap();
        assert_eq!(q.to_display_string(), "1000.0000000000000000");
        // Exact short division still shows the PG scale.
        assert_eq!(
            d("1").div(&d("2")).unwrap().to_display_string(),
            "0.50000000000000000000"
        );
        assert!(matches!(d("1").div(&d("0")), Err(Error::DivisionByZero)));
        assert!(matches!(
            d("1.5").rem(&d("0.0")),
            Err(Error::DivisionByZero)
        ));
    }

    #[test]
    fn rounding_half_away_and_typmod() {
        assert_eq!(d("2.5").round(0).to_display_string(), "3");
        assert_eq!(d("-2.5").round(0).to_display_string(), "-3");
        assert_eq!(d("2.45").round(1).to_display_string(), "2.5");
        assert_eq!(d("2.44").round(1).to_display_string(), "2.4");
        assert_eq!(d("123.456").round(-1).to_display_string(), "120");
        assert_eq!(d("125").round(-1).to_display_string(), "130");
        assert_eq!(d("-125").round(-1).to_display_string(), "-130");
        assert_eq!(d("1.5").round(2).to_display_string(), "1.50");
        assert_eq!(d("1.99").trunc(1).to_display_string(), "1.9");
        assert_eq!(d("-1.99").trunc(1).to_display_string(), "-1.9");
        // numeric(10,2) assignment rounding + overflow.
        assert_eq!(
            d("1.005")
                .apply_precision_scale(Some(10), 2)
                .unwrap()
                .to_display_string(),
            "1.01"
        );
        assert_eq!(
            d("1.004")
                .apply_precision_scale(Some(10), 2)
                .unwrap()
                .to_display_string(),
            "1.00"
        );
        assert_eq!(
            d("99999999.99")
                .apply_precision_scale(Some(10), 2)
                .unwrap()
                .to_display_string(),
            "99999999.99"
        );
        assert!(matches!(
            d("99999999.995").apply_precision_scale(Some(10), 2),
            Err(Error::Overflow(ref m)) if m.contains("numeric field overflow")
        ));
        assert!(matches!(
            d("100000000").apply_precision_scale(Some(10), 2),
            Err(Error::Overflow(_))
        ));
        // Negative scale typmod.
        assert_eq!(
            d("1234567")
                .apply_precision_scale(Some(10), -3)
                .unwrap()
                .to_display_string(),
            "1235000"
        );
        assert_eq!(
            d("-1234567")
                .apply_precision_scale(Some(10), -3)
                .unwrap()
                .to_display_string(),
            "-1235000"
        );
        assert_eq!(
            d("99999999999")
                .apply_precision_scale(Some(10), -3)
                .unwrap()
                .to_display_string(),
            "100000000000"
        );
        assert!(matches!(
            d("9999999999999").apply_precision_scale(Some(10), -3),
            Err(Error::Overflow(_))
        ));
        // Fixed coefficients.
        assert_eq!(
            d("1.50")
                .to_fixed_coeff(crate::types::encode_numeric_typmod(10, 2))
                .unwrap(),
            FixedCoeff::F8(150)
        );
        assert_eq!(
            d("12345678901234567890.5")
                .to_fixed_coeff(crate::types::encode_numeric_typmod(38, 1))
                .unwrap(),
            FixedCoeff::F16(123456789012345678905)
        );
        assert!(matches!(
            Decimal::PosInf.to_fixed_coeff(crate::types::encode_numeric_typmod(10, 2)),
            Err(Error::Overflow(_))
        ));
    }

    #[test]
    fn pg_binary_golden_vectors() {
        // Golden bytes from PG numeric_send layout.
        let hex = |v: &Decimal| -> String {
            v.to_pg_binary()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect()
        };
        // 1.5: ndigits2 weight0 sign0 dscale1 digits [1, 5000] (NBASE=10000)
        assert_eq!(hex(&d("1.5")), "000200000000000100011388");
        // -1.5: sign 0x4000
        assert_eq!(hex(&d("-1.5")), "000200004000000100011388");
        // 0: ndigits0
        assert_eq!(hex(&Decimal::zero(0)), "0000000000000000");
        // 0.00: ndigits0 weight0 sign0 dscale2
        assert_eq!(hex(&d("0.00")), "0000000000000002");
        // NaN / +-Infinity
        assert_eq!(hex(&Decimal::Nan), "00000000c0000000");
        assert_eq!(hex(&Decimal::PosInf), "00000000d0000000");
        assert_eq!(hex(&Decimal::NegInf), "00000000f0000000");
        // 1000: fits in one base-10000 group -> ndigits1 weight0 digit[1000]
        assert_eq!(hex(&d("1000")), "000100000000000003e8");
        // 10000: trailing zero group stripped -> ndigits1 weight1 digit[1]
        assert_eq!(hex(&d("10000")), "00010001000000000001");
        // Round trips incl. specials and big values.
        for s in [
            "0",
            "0.00",
            "1",
            "-1",
            "1.5",
            "-1.50",
            "123456789.123456789",
            "1000",
            "0.00123",
            "999999999999999999999999999999",
            "5e-10",
            "12300.5",
        ] {
            let v = d(s);
            let back = Decimal::from_pg_binary(&v.to_pg_binary()).expect("decode");
            assert_eq!(back, v, "{s}");
            assert_eq!(
                back.to_display_string(),
                v.to_display_string(),
                "{s} display"
            );
        }
        for v in [Decimal::Nan, Decimal::PosInf, Decimal::NegInf] {
            assert_eq!(Decimal::from_pg_binary(&v.to_pg_binary()).unwrap(), v);
        }
        // Invalid inputs.
        assert!(Decimal::from_pg_binary(&[0, 1]).is_err());
        // digit group 10000 (0x2710) is out of range for NBASE=10000
        assert!(Decimal::from_pg_binary(&hex_bytes("00010000000000002710")).is_err());
        // A genuine PG binary vector with a base-10000 digit >= 1000 decodes.
        assert_eq!(
            Decimal::from_pg_binary(&hex_bytes("000200000000000100011388")).unwrap(),
            d("1.5")
        );
        let mut bad_sign = d("1").to_pg_binary();
        bad_sign[5] = 0x80;
        assert!(Decimal::from_pg_binary(&bad_sign).is_err());
        let mut bad_digit = d("1").to_pg_binary();
        bad_digit[8] = 0xFF;
        assert!(Decimal::from_pg_binary(&bad_digit).is_err());
    }

    fn hex_bytes(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn pg_binary_zero_dscale() {
        // 0.00 sends dscale 2 with ndigits 0.
        let bytes = Decimal::zero(2).to_pg_binary();
        assert_eq!(bytes.len(), 8);
        assert_eq!(
            Decimal::from_pg_binary(&bytes).unwrap().to_display_string(),
            "0.00"
        );
    }

    /// The implementation encodes NULL as a zero-length offset span
    /// instead of the design's `u64::MAX` sentinel (§5.4). That is only
    /// sound if NO representable value can encode to zero bytes: a
    /// finite record always has a 12-byte header, every special has a
    /// 1-byte kind. This test pins that invariant across the whole
    /// value space we can construct (including zero, specials and a
    /// 200-digit coefficient), so an empty span is unambiguously NULL.
    #[test]
    fn var_blob_no_value_encodes_to_zero_bytes() {
        let mut cases: Vec<Decimal> = [
            "0",
            "0.00",
            "1",
            "-1",
            "1.5",
            "-0.25",
            "123456789012345678901234567890",
            "-123456789012345678901234567890.00123",
        ]
        .iter()
        .map(|s| d(s))
        .collect();
        cases.extend([Decimal::Nan, Decimal::PosInf, Decimal::NegInf]);
        cases.push(d(&format!("{}.0001", "9".repeat(200))));
        for value in cases {
            let bytes = value.to_var_blob();
            assert!(
                !bytes.is_empty(),
                "{:?} encoded to a zero-byte span (would be read as NULL)",
                value.to_display_string()
            );
        }
    }

    #[test]
    fn var_blob_round_trip_small_wide_big_and_specials() {
        // Variable-tier storage records (§6.3 / task N6) must preserve
        // the value, its display scale and its sign, across all three
        // finite tiers and all specials.
        let cases = [
            "0",
            "0.00",
            "1",
            "-1",
            "1.5",
            "-0.25",
            "123456789012345678901234567890",
            "-123456789012345678901234567890.00123",
        ];
        for text in cases {
            let d = d(text);
            let bytes = d.to_var_blob();
            let back = Decimal::from_var_blob(&bytes).unwrap();
            assert_eq!(back, d, "value for {text}");
            assert_eq!(
                back.to_display_string(),
                d.to_display_string(),
                "dscale for {text}"
            );
        }
        for special in [Decimal::Nan, Decimal::PosInf, Decimal::NegInf] {
            let bytes = special.to_var_blob();
            assert_eq!(Decimal::from_var_blob(&bytes).unwrap(), special);
        }
        // 200-digit coefficient (PG allows up to 131072 before the point).
        let big = d(&format!("{}{}", "9".repeat(200), ".0001"));
        let back = Decimal::from_var_blob(&big.to_var_blob()).unwrap();
        assert_eq!(back, big);
        assert_eq!(back.to_display_string(), big.to_display_string());
    }

    #[test]
    fn var_blob_rejects_malformed_records() {
        assert!(Decimal::from_var_blob(&[]).is_err());
        assert!(Decimal::from_var_blob(&[9]).is_err()); // unknown kind
        assert!(Decimal::from_var_blob(&[1, 0, 0]).is_err()); // truncated header
        let mut finite = d("1").to_var_blob();
        // Claim 2 limbs but provide none.
        finite[8..12].copy_from_slice(&2u32.to_le_bytes());
        assert!(Decimal::from_var_blob(&finite).is_err());
        assert!(Decimal::from_var_blob(&[1, 0, 0, 0, 0, 0, 0, 0, 0, 0]).is_err());
    }

    /// Unconstrained `numeric` round-trips specials through both text
    /// and the PG binary wire format (task N6 proving test), and wide
    /// coefficients survive arithmetic exactly.
    #[test]
    fn numeric_var_specials_text_binary_and_wide_arithmetic() {
        for (text, expected) in [
            ("NaN", Decimal::Nan),
            ("Infinity", Decimal::PosInf),
            ("-Infinity", Decimal::NegInf),
            ("inf", Decimal::PosInf),
        ] {
            let parsed = Decimal::parse(text).expect("parse special");
            assert_eq!(parsed, expected, "text {text}");
            assert_eq!(parsed.to_display_string(), expected.to_display_string());
            assert_eq!(
                Decimal::from_pg_binary(&parsed.to_pg_binary()).expect("PG binary"),
                expected
            );
            assert_eq!(
                Decimal::from_var_blob(&parsed.to_var_blob()).expect("var blob"),
                expected
            );
        }
        let big = d(&format!("{}.12345", "9".repeat(200)));
        assert_eq!(Decimal::from_var_blob(&big.to_var_blob()).unwrap(), big);
        assert_eq!(Decimal::from_pg_binary(&big.to_pg_binary()).unwrap(), big);
        // 200-digit arithmetic: 10^200 + 1 is exact.
        let power = d(&format!("1{}", "0".repeat(200)));
        let sum = power.add(&d("1")).expect("wide add");
        assert_eq!(sum.to_display_string(), format!("1{}1", "0".repeat(199)));
    }

    #[test]
    fn float_conversions_pg_shortest() {
        assert_eq!(Decimal::from_f64(0.1).to_display_string(), "0.1");
        assert_eq!(
            Decimal::from_f64(0.1)
                .add(&Decimal::from_f64(0.2))
                .unwrap()
                .to_display_string(),
            "0.3"
        );
        assert_eq!(Decimal::from_f32(0.1f32).to_display_string(), "0.1");
        assert_eq!(d("1.5").to_f64(), 1.5);
        assert_eq!(d("0.1").to_f64(), 0.1);
        assert!(Decimal::nan().to_f64().is_nan());
        assert_eq!(Decimal::PosInf.to_f64(), f64::INFINITY);
        assert_eq!(d("-0.25").to_f64(), -0.25);
    }

    #[test]
    fn to_f64_is_bit_identical_to_str_parse() {
        // N5: every decimal literal that becomes a DOUBLE must round to
        // exactly the same f64 bits as Rust's correctly-rounded
        // `str::parse::<f64>`. Exercise both the allocation-free `Small`
        // fast path and the big/slow path with long, random literals.
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut rand = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let check = |s: &str| {
            let expected: f64 = s.parse().unwrap_or_else(|_| panic!("bad literal {s:?}"));
            let got = d(s).to_f64();
            if expected == 0.0 {
                // Decimal canonicalises the sign of zero; the fast INSERT
                // path preserves -0.0 separately (see exec.rs).
                assert_eq!(got, 0.0, "bits for {s:?}");
            } else {
                assert_eq!(
                    got.to_bits(),
                    expected.to_bits(),
                    "bits for {s:?}: got {got:?} expected {expected:?}"
                );
            }
        };

        // Hand-picked rounding-boundary / long / extreme literals.
        for s in [
            "0.1",
            "0.2",
            "0.3",
            "1.5",
            "2.5",
            "9007199254740993", // 2^53 + 1 (rounds to 2^53)
            "9007199254740992", // 2^53 exactly
            "0.1000000000000000055511151231257827021181583404541015625",
            "1.7976931348623157e308",  // near f64::MAX
            "2.2250738585072014e-308", // smallest normal
            "5e-324",                  // smallest subnormal
            "1e-400",                  // underflows to zero
            "1e400",                   // overflows to infinity
            "123456789012345678901234567890.123456789",
            "-123456789012345678901234567890.123456789",
            "3.141592653589793238462643383279502884197169399375105820974944592307816406286",
        ] {
            check(s);
        }

        // Deterministic random literals: varying digit counts, decimal
        // point positions and signed exponents, both signs.
        for _ in 0..5000 {
            let ndigits = 1 + (rand() % 40) as usize;
            let mut digits = String::with_capacity(ndigits);
            digits.push(char::from(b'1' + (rand() % 9) as u8));
            for _ in 1..ndigits {
                digits.push(char::from(b'0' + (rand() % 10) as u8));
            }
            let point = 1 + (rand() % ndigits as u64) as usize;
            let exp = (rand() % 80) as i64 - 40;
            let sign = if rand() % 2 == 0 { "" } else { "-" };
            let mantissa = if point == ndigits {
                digits.clone()
            } else {
                format!("{}.{}", &digits[..point], &digits[point..])
            };
            let s = format!("{sign}{mantissa}e{exp:+}");
            check(&s);
        }
    }

    #[test]
    fn sentinel_unreachability_fuzz() {
        // §5.3 invariant: for every legal (p, s) in tier, the largest
        // typmod-valid coefficient magnitude is < 10^p <= 10^18 (F8) /
        // 10^38 (F16), hence never the i64::MIN / i128::MIN sentinel.
        // Deterministic pseudo-random sweep over (p, s) and boundary
        // coefficients.
        let mut state: u64 = 0x1234_5678_9abc_def0;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..4000 {
            let p = (next() % 38 + 1) as u16;
            let s = ((next() % 77) as i32 - 38) as i16;
            let tm = crate::types::encode_numeric_typmod(p, s);
            // The maximal valid value: 10^p - 1 as a coefficient at scale s.
            let coeff_digits = "9".repeat(p as usize);
            let coeff: i128 = coeff_digits.parse().unwrap();
            let v = if p <= 18 {
                Decimal::from_coeff8(coeff as i64, i32::from(s))
            } else {
                Decimal::from_coeff16(coeff, i32::from(s))
            };
            let got = v.to_fixed_coeff(tm).expect("max coeff must fit tier");
            match (p <= 18, got) {
                (true, FixedCoeff::F8(c)) => {
                    assert_ne!(c, i64::MIN);
                    assert_eq!(i128::from(c), coeff);
                }
                (false, FixedCoeff::F16(c)) => {
                    assert_ne!(c, i128::MIN);
                    assert_eq!(c, coeff);
                }
                _ => panic!("tier mismatch p={p}"),
            }
            // 10^p itself (p+1 digits) must overflow a scale-0 typmod.
            let over = format!("1{}", "0".repeat(p as usize));
            let over_dec = Decimal::parse(&over).unwrap();
            assert!(matches!(
                over_dec.apply_precision_scale(Some(p), 0),
                Err(Error::Overflow(_))
            ));
        }
        // Explicit boundary checks (§5.3).
        assert_eq!(10i128.pow(18) - 1, 999_999_999_999_999_999);
        assert!(10i128.pow(18) - 1 < i64::MAX as i128);
        let ten38: i128 = format!("1{}", "0".repeat(38)).parse().unwrap();
        assert_eq!(10i128.pow(38), ten38);
        assert!(ten38 < i128::MAX);
    }

    #[test]
    fn coeff_at_scale_exactness() {
        assert_eq!(d("1.50").coeff_i128_at_scale(2), Some(150));
        assert_eq!(d("1.50").coeff_i128_at_scale(1), Some(15));
        assert_eq!(d("1.55").coeff_i128_at_scale(1), None);
        assert_eq!(d("1500").coeff_i128_at_scale(-2), Some(15));
        assert_eq!(d("1501").coeff_i128_at_scale(-2), None);
        assert_eq!(d("0.00").coeff_i128_at_scale(2), Some(0));
        assert_eq!(
            Decimal::from_i128(i128::MIN).coeff_i128_at_scale(0),
            Some(i128::MIN)
        );
    }
}
