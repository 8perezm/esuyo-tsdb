//! UUID / GUID scalar type (docs/KDB-PARITY.md item 5).
//!
//! A UUID is exactly 16 bytes, both on disk (a flat, headerless column
//! file like every other fixed-width type) and in memory (a transparent
//! `[u8; 16]`, alignment 1, so mmap bytes can be borrowed zero-copy).
//! The PostgreSQL wire OID is 2950; the text form is the canonical
//! lowercase `8-4-4-4-12` hexadecimal spelling and the binary form is
//! the same 16 bytes in network field order.
//!
//! # NULL sentinel decision
//!
//! kdb+ represents a null GUID as the all-zero GUID. PostgreSQL does
//! **not** reserve any bit pattern — the all-zero UUID is an ordinary,
//! storable value — so this engine cannot be byte-for-byte compatible
//! with both. Following the project's in-band-sentinel convention for
//! every other fixed-width type (design §5.1 of the numeric-types design notes),
//! v1 chooses **the all-zero UUID as the NULL sentinel**, matching kdb+
//! and costing one otherwise-representable value. A genuine all-zero
//! UUID is rejected on every value-bearing write path with SQLSTATE
//! `22003` (`Error::Overflow`), never silently turned into NULL. This
//! deviation from PostgreSQL is recorded in the UUID design notes.

use std::fmt;
#[cfg(not(feature = "server"))]
use std::sync::atomic::{AtomicU64, Ordering};

use crate::error::{Error, Result};

/// The 16-byte NULL sentinel (kdb+'s null GUID).
pub const UUID_NULL: Uuid = Uuid([0u8; 16]);

/// A 128-bit UUID/GUID. Stored as raw bytes in PostgreSQL's network
/// field order, so the binary wire form and the on-disk form are
/// identical and need no byte swapping.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Uuid([u8; 16]);

impl Uuid {
    /// Construct from 16 raw bytes (PostgreSQL binary field order).
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// Borrow the 16 raw bytes.
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    /// Consume into the raw byte array.
    pub const fn into_bytes(self) -> [u8; 16] {
        self.0
    }

    /// Whether this is the NULL sentinel (all-zero).
    pub fn is_null(self) -> bool {
        self.0 == [0u8; 16]
    }

    /// Parse a PostgreSQL-accepted UUID text form: the canonical
    /// hyphenated spelling (case-insensitive), the bare 32-hex form,
    /// optional `{}` braces and an optional `urn:uuid:` prefix.
    pub fn parse(text: &str) -> Result<Self> {
        let bad = || Error::TypeError(format!("invalid input syntax for type uuid: {text:?}"));
        let mut s = text.trim();
        if let Some(rest) = s
            .strip_prefix("urn:uuid:")
            .or_else(|| s.strip_prefix("URN:UUID:"))
        {
            s = rest;
        }
        if s.starts_with('{') && s.ends_with('}') && s.len() >= 2 {
            s = &s[1..s.len() - 1];
        }
        // PostgreSQL ignores the conventional dashes; accept them in
        // any position but require exactly 32 hexadecimal digits.
        let mut bytes = [0u8; 16];
        let mut nibble: Option<u8> = None;
        let mut count = 0usize;
        for &b in s.as_bytes() {
            let v = match b {
                b'-' | b' ' => continue,
                b'0'..=b'9' => b - b'0',
                b'a'..=b'f' => b - b'a' + 10,
                b'A'..=b'F' => b - b'A' + 10,
                _ => return Err(bad()),
            };
            if let Some(hi) = nibble.take() {
                bytes[count] = (hi << 4) | v;
                count += 1;
            } else {
                nibble = Some(v);
            }
        }
        if nibble.is_some() || count != 16 {
            return Err(bad());
        }
        Ok(Self(bytes))
    }

    /// Decode a PostgreSQL binary UUID field (exactly 16 bytes).
    pub fn from_binary(bytes: &[u8]) -> Result<Self> {
        let arr: [u8; 16] = bytes
            .try_into()
            .map_err(|_| Error::TypeError("invalid binary UUID: expected 16 bytes".into()))?;
        Ok(Self(arr))
    }

    /// Reject an all-zero UUID on a value-bearing write path (the
    /// sentinel is reserved for NULL). Mirrors `checked_long` et al.
    pub fn checked(self) -> Result<Self> {
        if self.is_null() {
            Err(Error::Overflow(
                "uuid all-zero value is reserved for NULL".to_string(),
            ))
        } else {
            Ok(self)
        }
    }

    /// Generate a random (version 4) UUID, as PostgreSQL's
    /// `gen_random_uuid()`. The all-zero sentinel is never returned.
    pub fn gen_random() -> Result<Self> {
        let mut bytes = [0u8; 16];
        #[cfg(feature = "server")]
        getrandom::fill(&mut bytes)
            .map_err(|e| Error::Unsupported(format!("OS RNG unavailable: {e}")))?;
        #[cfg(not(feature = "server"))]
        {
            // Library-only builds have no `getrandom` dependency. Use
            // a process-local counter mixed with wall-clock entropy;
            // the SQL function is only exposed with the server feature
            // in practice, so this path is a correctness fallback, not
            // a security boundary.
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let t = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0);
            let seed = t ^ n.rotate_left(17) ^ (&bytes as *const _ as usize as u64);
            for (i, b) in bytes.iter_mut().enumerate() {
                let x = seed
                    .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                    .wrapping_add(i as u64)
                    .rotate_left((i * 7) as u32);
                *b = x as u8;
            }
        }
        // RFC 4122 version 4, variant 10xx.
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        let uuid = Self(bytes);
        if uuid.is_null() {
            return Self::gen_random();
        }
        Ok(uuid)
    }

    /// Canonical lowercase hyphenated text.
    pub fn to_display_string(self) -> String {
        self.to_string()
    }
}

impl fmt::Display for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let b = &self.0;
        write!(
            f,
            "{:02x}{:02x}{:02x}{:02x}-\
             {:02x}{:02x}-\
             {:02x}{:02x}-\
             {:02x}{:02x}-\
             {:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
            b[0],
            b[1],
            b[2],
            b[3],
            b[4],
            b[5],
            b[6],
            b[7],
            b[8],
            b[9],
            b[10],
            b[11],
            b[12],
            b[13],
            b[14],
            b[15]
        )
    }
}

impl fmt::Debug for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Uuid({self})")
    }
}

impl TryFrom<&str> for Uuid {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self> {
        Self::parse(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEXT: &str = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";

    #[test]
    fn uuid_text_round_trip_and_forms() {
        let u = Uuid::parse(TEXT).expect("valid uuid");
        assert_eq!(u.to_string(), TEXT);
        assert_eq!(u.to_display_string(), TEXT);
        assert_eq!(Uuid::parse(&TEXT.to_ascii_uppercase()).unwrap(), u);
        assert_eq!(Uuid::parse("a0eebc999c0b4ef8bb6d6bb9bd380a11").unwrap(), u);
        assert_eq!(Uuid::parse(&format!("{{{TEXT}}}")).unwrap(), u);
        assert_eq!(Uuid::parse(&format!("urn:uuid:{TEXT}")).unwrap(), u);
        assert_eq!(Uuid::from_binary(u.as_bytes()).unwrap(), u);
        assert_eq!(u.as_bytes()[6] & 0xf0, 0x40);
    }

    #[test]
    fn uuid_rejects_bad_text_and_binary() {
        for bad in [
            "",
            "not-a-uuid",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a111",
            "g0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
        ] {
            assert!(Uuid::parse(bad).is_err(), "{bad}");
        }
        assert!(Uuid::from_binary(&[0u8; 15]).is_err());
        assert!(Uuid::from_binary(&[0u8; 17]).is_err());
    }

    #[test]
    fn uuid_null_sentinel_and_random() {
        assert_eq!(UUID_NULL, Uuid([0u8; 16]));
        assert!(UUID_NULL.is_null());
        assert!(matches!(UUID_NULL.checked(), Err(Error::Overflow(_))));
        let u = Uuid::parse(TEXT).unwrap();
        assert!(!u.is_null());
        assert_eq!(u.checked().unwrap(), u);
        let a = Uuid::gen_random().expect("rng");
        let b = Uuid::gen_random().expect("rng");
        assert_ne!(a, b);
        assert!(!a.is_null());
        assert_eq!(a.as_bytes()[6] & 0xf0, 0x40, "version 4");
        assert_eq!(a.as_bytes()[8] & 0xc0, 0x80, "variant 10xx");
    }
}
