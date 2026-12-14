//! Codec 5 (`LZ4_BLOCK`) over raw little-endian column bytes.
//!
//! LZ4 is bitwise: NaN payloads, `-0.0` and negative extremes round-trip
//! unchanged, which is why design §3.2 selects it for Real/Float and as the
//! high-entropy fallback for Long/Numeric/Uuid. The decoder writes into a
//! buffer sized from the block's validated row count, never from the
//! compressed stream's self-reported size.

use crate::error::Result;

use super::bits::{take_u32, u32_to};
use super::corrupt;

pub(crate) fn encode_lz4_block(raw: &[u8], width: usize, rows: usize) -> Result<Vec<u8>> {
    if raw.len() != rows * width {
        return Err(corrupt("LZ4 block raw length mismatch"));
    }
    if raw.len() > u32::MAX as usize {
        return Err(corrupt("LZ4 block too large"));
    }
    let mut out = Vec::new();
    u32_to(&mut out, raw.len() as u32);
    if raw.is_empty() {
        return Ok(out);
    }
    let max = lz4_flex::block::get_maximum_output_size(raw.len());
    let mut compressed = vec![0u8; max];
    let written = lz4_flex::block::compress_into(raw, &mut compressed)
        .map_err(|e| corrupt(format!("lz4 compression failed: {e}")))?;
    compressed.truncate(written);
    out.extend_from_slice(&compressed);
    Ok(out)
}

pub(crate) fn decode_lz4_block(bytes: &[u8], width: usize, rows: usize) -> Result<Vec<u8>> {
    let mut cursor = 0usize;
    let declared = take_u32(bytes, &mut cursor)? as usize;
    let expected = rows
        .checked_mul(width)
        .ok_or_else(|| corrupt("LZ4 output length overflow"))?;
    if declared != expected {
        return Err(corrupt(format!(
            "LZ4 uncompressed length {declared} != expected {expected}"
        )));
    }
    let compressed = bytes
        .get(cursor..)
        .ok_or_else(|| corrupt("truncated LZ4 block"))?;
    if expected == 0 {
        return if compressed.is_empty() {
            Ok(Vec::new())
        } else {
            Err(corrupt("trailing bytes in empty LZ4 block"))
        };
    }
    if compressed.is_empty() {
        return Err(corrupt("empty LZ4 payload"));
    }
    let mut out = vec![0u8; expected];
    let written = lz4_flex::block::decompress_into(compressed, &mut out)
        .map_err(|e| corrupt(format!("lz4 decompression failed: {e}")))?;
    if written != expected {
        return Err(corrupt(format!(
            "LZ4 decoded {written} bytes, expected {expected}"
        )));
    }
    Ok(out)
}
