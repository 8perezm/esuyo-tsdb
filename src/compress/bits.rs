//! Bounds-checked bit/word primitives shared by the in-tree codecs.
//!
//! Every reader is total over arbitrary bytes: length fields are checked with
//! `checked_add` before slicing, and no allocation is sized from an untrusted
//! value without an independent cross-check against the block's row count.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::error::Result;

use super::{bitpack, delta, dict, lz4, CodecId};

static NONCE: AtomicU64 = AtomicU64::new(0);

/// Unique suffix for temp files created by this module.
pub(crate) fn unique_nonce() -> u64 {
    NONCE.fetch_add(1, Ordering::Relaxed)
}

/// Minimum number of bits needed to hold `max` (0 for `max == 0`).
pub(crate) fn bits_for(max: u128) -> u8 {
    if max == 0 {
        0
    } else {
        128 - max.leading_zeros() as u8
    }
}

/// Low-bit mask for a word of `width` bytes.
pub(crate) fn width_mask(width: usize) -> u128 {
    match width {
        16 => u128::MAX,
        _ => (1u128 << (width * 8)) - 1,
    }
}

/// Read one little-endian unsigned word of `width ∈ {1,2,4,8,16}` bytes.
pub(crate) fn word_at(bytes: &[u8], off: usize, width: usize) -> Result<u128> {
    if !matches!(width, 1 | 2 | 4 | 8 | 16) {
        return Err(super::corrupt(format!("unsupported word width {width}")));
    }
    let end = off
        .checked_add(width)
        .ok_or_else(|| super::corrupt("word offset overflow"))?;
    let s = bytes
        .get(off..end)
        .ok_or_else(|| super::corrupt("truncated word"))?;
    Ok(match width {
        1 => s[0] as u128,
        2 => u16::from_le_bytes([s[0], s[1]]) as u128,
        4 => u32::from_le_bytes([s[0], s[1], s[2], s[3]]) as u128,
        8 => u64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]) as u128,
        16 => u128::from_le_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7], s[8], s[9], s[10], s[11], s[12], s[13],
            s[14], s[15],
        ]),
        _ => unreachable!(),
    })
}

/// Append one little-endian unsigned word of `width` bytes.
pub(crate) fn put_word(out: &mut Vec<u8>, value: u128, width: usize) {
    let value = value & width_mask(width);
    match width {
        1 => out.push(value as u8),
        2 => out.extend_from_slice(&(value as u16).to_le_bytes()),
        4 => out.extend_from_slice(&(value as u32).to_le_bytes()),
        8 => out.extend_from_slice(&(value as u64).to_le_bytes()),
        16 => out.extend_from_slice(&value.to_le_bytes()),
        _ => unreachable!("put_word called with validated width"),
    }
}

/// Whether `raw` (a multiple of `width` bytes) contains the given raw sentinel
/// bit pattern.
pub(crate) fn contains_word(raw: &[u8], width: usize, sentinel: u128) -> bool {
    raw.chunks_exact(width)
        .any(|chunk| word_at(chunk, 0, width).is_ok_and(|v| v == sentinel))
}

/// Little-endian bit writer with a `u64` accumulator. `put` handles widths up
/// to 128 by splitting into ≤64-bit chunks; the final partial byte is explicitly
/// zero-padded so encoding is deterministic (§8.3).
pub(crate) struct BitWriter {
    out: Vec<u8>,
    buf: u64,
    nbits: u8,
}

impl BitWriter {
    pub(crate) fn new() -> Self {
        Self {
            out: Vec::new(),
            buf: 0,
            nbits: 0,
        }
    }

    pub(crate) fn put(&mut self, value: u128, bits: u8) -> Result<()> {
        if bits > 128 {
            return Err(super::corrupt("bit width out of range"));
        }
        let mut remaining = bits as u32;
        let mut value = value;
        while remaining > 0 {
            // `self.nbits` is always 0..=7 here (flushed at the end of each
            // iteration), so `space` is 57..=64 and the shift is safe.
            let space = 64 - self.nbits as u32;
            let take = remaining.min(space);
            let mask = (1u128 << take) - 1;
            let chunk = (value & mask) as u64;
            self.buf |= chunk << self.nbits;
            self.nbits += take as u8;
            value >>= take;
            remaining -= take;
            while self.nbits >= 8 {
                self.out.push(self.buf as u8);
                self.buf >>= 8;
                self.nbits -= 8;
            }
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Vec<u8> {
        // `buf` holds < 8 bits. Emit it zero-extended so the stream length is
        // exactly ceil(bits / 8); dropping it would make every codec whose bit
        // count is not a multiple of eight lose its final value.
        if self.nbits > 0 {
            self.out.push(self.buf as u8);
        }
        self.out
    }
}

/// Bounds-checked little-endian bit reader mirroring [`BitWriter`].
pub(crate) struct BitReader<'a> {
    data: &'a [u8],
    pos: usize,
    buf: u64,
    nbits: u8,
}

impl<'a> BitReader<'a> {
    pub(crate) fn new(data: &'a [u8]) -> Self {
        Self {
            data,
            pos: 0,
            buf: 0,
            nbits: 0,
        }
    }

    pub(crate) fn get(&mut self, bits: u8) -> Result<u128> {
        if bits > 128 {
            return Err(super::corrupt("bit width out of range"));
        }
        let mut out = 0u128;
        let mut shift = 0u32;
        let mut remaining = bits as u32;
        while remaining > 0 {
            // Refill one byte only when the accumulator is empty. Loading
            // eagerly whenever `nbits < 8` would consume a whole extra byte
            // every few values and reject a perfectly valid stream.
            if self.nbits == 0 {
                let byte = *self
                    .data
                    .get(self.pos)
                    .ok_or_else(|| super::corrupt("truncated bit stream"))?;
                self.pos += 1;
                self.buf = u64::from(byte);
                self.nbits = 8;
            }
            let take = remaining.min(u32::from(self.nbits));
            let mask = (1u64 << take) - 1;
            out |= ((self.buf & mask) as u128) << shift;
            self.buf >>= take;
            self.nbits -= take as u8;
            shift += take;
            remaining -= take;
        }
        Ok(out)
    }

    /// Require that no non-zero padding bits remain. A flipped padding bit is
    /// treated as corruption rather than silently ignored.
    pub(crate) fn finish(&self) -> Result<()> {
        if self.buf >> self.nbits != 0 {
            return Err(super::corrupt("non-zero padding in bit stream"));
        }
        let trailing = self.data.get(self.pos..).unwrap_or(&[]);
        if trailing.len() > 1 || trailing.iter().any(|&b| b != 0) {
            return Err(super::corrupt("trailing bytes in bit stream"));
        }
        Ok(())
    }
}

/// Shared exception list: `[count u32][(position u32, raw value width) ...]`.
/// Positions must be strictly increasing and inside the block.
pub(crate) fn write_exceptions(out: &mut Vec<u8>, exceptions: &[(u32, u128)], width: usize) {
    u32_to(out, exceptions.len() as u32);
    for &(pos, value) in exceptions {
        u32_to(out, pos);
        put_word(out, value, width);
    }
}

pub(crate) fn read_exceptions(
    bytes: &[u8],
    cursor: &mut usize,
    width: usize,
    rows: usize,
) -> Result<Vec<(u32, u128)>> {
    let count = take_u32(bytes, cursor)? as usize;
    if count > rows {
        return Err(super::corrupt(format!(
            "exception count {count} exceeds block rows {rows}"
        )));
    }
    let mut out = Vec::with_capacity(count);
    let mut last: Option<u32> = None;
    for _ in 0..count {
        let pos = take_u32(bytes, cursor)?;
        if pos as usize >= rows || last.is_some_and(|p| p >= pos) {
            return Err(super::corrupt("exception position out of order or range"));
        }
        let value = word_at(bytes, *cursor, width)?;
        *cursor = cursor
            .checked_add(width)
            .ok_or_else(|| super::corrupt("cursor overflow"))?;
        last = Some(pos);
        out.push((pos, value));
    }
    Ok(out)
}

/// Byte count of a bit-packed stream of `rows × bits` bits.
pub(crate) fn packed_len(rows: usize, bits: u8) -> Result<usize> {
    let total = rows
        .checked_mul(bits as usize)
        .ok_or_else(|| super::corrupt("packed stream length overflow"))?;
    Ok(total / 8 + usize::from(total % 8 != 0))
}

pub(crate) fn u16_to(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn u32_to(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn u64_to(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn take_u16(bytes: &[u8], cursor: &mut usize) -> Result<u16> {
    let end = cursor
        .checked_add(2)
        .ok_or_else(|| super::corrupt("cursor overflow"))?;
    let s = bytes
        .get(*cursor..end)
        .ok_or_else(|| super::corrupt("truncated u16"))?;
    *cursor = end;
    Ok(u16::from_le_bytes([s[0], s[1]]))
}

pub(crate) fn take_u32(bytes: &[u8], cursor: &mut usize) -> Result<u32> {
    let end = cursor
        .checked_add(4)
        .ok_or_else(|| super::corrupt("cursor overflow"))?;
    let s = bytes
        .get(*cursor..end)
        .ok_or_else(|| super::corrupt("truncated u32"))?;
    *cursor = end;
    Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

/// Decode one self-contained block. Dispatch lives here so both the sequential
/// and rayon paths share exactly the same validation and error behaviour.
pub(crate) fn decode_block(
    codec: CodecId,
    bytes: &[u8],
    width: usize,
    rows: usize,
) -> Result<Vec<u8>> {
    match codec {
        CodecId::Raw => Err(super::corrupt("RAW has no .cz block")),
        CodecId::Const => bitpack::decode_const(bytes, width, rows),
        CodecId::BitPackFor => bitpack::decode_bitpack_for(bytes, width, rows),
        CodecId::DeltaBitPack => delta::decode_delta_bitpack(bytes, width, rows),
        CodecId::DictBitPack => dict::decode_dict_bitpack(bytes, width, rows),
        CodecId::Lz4Block => lz4::decode_lz4_block(bytes, width, rows),
    }
}

/// Encode one block, dispatching to the selected codec implementation.
pub(crate) fn encode_block(
    codec: CodecId,
    raw: &[u8],
    width: usize,
    rows: usize,
    sentinel: Option<u128>,
) -> Result<Vec<u8>> {
    if raw.len() != rows * width {
        return Err(super::corrupt("block raw length mismatch"));
    }
    match codec {
        CodecId::Raw => Err(super::corrupt("RAW has no .cz block")),
        CodecId::Const => bitpack::encode_const(raw, width, rows, sentinel),
        CodecId::BitPackFor => bitpack::encode_bitpack_for(raw, width, rows, sentinel),
        CodecId::DeltaBitPack => delta::encode_delta_bitpack(raw, width, rows, sentinel),
        CodecId::DictBitPack => dict::encode_dict_bitpack(raw, width, rows, sentinel),
        CodecId::Lz4Block => lz4::encode_lz4_block(raw, width, rows),
    }
}
