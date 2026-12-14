//! Codecs 1 (`CONST`) and 2 (`BITPACK_FOR`).
//!
//! `CONST` is chosen only when every value in the block is bit-identical; the
//! one stored word is repeated on decode. `BITPACK_FOR` stores a frame-of-
//! reference bias, a bit width and a sorted list of raw-value exceptions
//! (NULL sentinels), then bit-packs `value − bias` for every row. Exceptions
//! occupy a zero-delta placeholder in the packed stream and are overwritten
//! after unpacking, so decoded values — including every NaN bit pattern and
//! signed extreme — are bit-identical to the input (invariant I3).

use crate::error::Result;

use super::bits::{
    bits_for, packed_len, put_word, read_exceptions, take_u16, width_mask, word_at, BitReader,
    BitWriter,
};
use super::corrupt;

/// `CONST` block: `[flag u8][word width]`; flag bit0 marks an all-NULL block.
pub(crate) fn encode_const(
    raw: &[u8],
    width: usize,
    rows: usize,
    sentinel: Option<u128>,
) -> Result<Vec<u8>> {
    if rows == 0 {
        return Err(corrupt("CONST requires at least one row"));
    }
    let first = word_at(raw, 0, width)?;
    if raw
        .chunks_exact(width)
        .skip(1)
        .any(|chunk| word_at(chunk, 0, width).is_ok_and(|v| v != first))
    {
        return Err(corrupt("CONST block values are not all equal"));
    }
    let mut out = Vec::with_capacity(width + 1);
    out.push(u8::from(sentinel == Some(first)));
    put_word(&mut out, first, width);
    Ok(out)
}

pub(crate) fn decode_const(bytes: &[u8], width: usize, rows: usize) -> Result<Vec<u8>> {
    if bytes.len() != width + 1 || bytes[0] > 1 {
        return Err(corrupt("malformed CONST block header"));
    }
    let value = word_at(bytes, 1, width)?;
    let mut out = Vec::with_capacity(
        rows.checked_mul(width)
            .ok_or_else(|| corrupt("CONST output length overflow"))?,
    );
    for _ in 0..rows {
        put_word(&mut out, value, width);
    }
    Ok(out)
}

/// `BITPACK_FOR` block:
/// `[bias width][bit_width u16][exceptions][packed deltas]`.
pub(crate) fn encode_bitpack_for(
    raw: &[u8],
    width: usize,
    rows: usize,
    sentinel: Option<u128>,
) -> Result<Vec<u8>> {
    let mask = width_mask(width);
    let words: Vec<u128> = (0..rows)
        .map(|i| word_at(raw, i * width, width))
        .collect::<Result<_>>()?;

    let mut exceptions = Vec::new();
    let mut min = mask;
    let mut max = 0u128;
    for (i, &value) in words.iter().enumerate() {
        if sentinel == Some(value) {
            exceptions.push((i as u32, value));
            continue;
        }
        min = min.min(value);
        max = max.max(value);
    }
    // All rows were exceptions (e.g. an all-NULL block): keep a zero bias and
    // bit width so the packed stream is empty.
    if exceptions.len() == rows {
        min = 0;
        max = 0;
    }
    let bit_width = bits_for(max - min);

    let mut out = Vec::with_capacity(width + 2 + exceptions.len() * (4 + width) + rows / 8 + 1);
    put_word(&mut out, min, width);
    super::bits::u16_to(&mut out, bit_width as u16);
    super::bits::write_exceptions(&mut out, &exceptions, width);

    let mut writer = BitWriter::new();
    for &value in &words {
        let delta = if sentinel == Some(value) {
            0
        } else {
            value - min
        };
        writer.put(delta, bit_width)?;
    }
    out.extend_from_slice(&writer.finish());
    Ok(out)
}

pub(crate) fn decode_bitpack_for(bytes: &[u8], width: usize, rows: usize) -> Result<Vec<u8>> {
    let mut cursor = 0usize;
    let bias = word_at(bytes, cursor, width)?;
    cursor += width;
    let bit_width = take_u16(bytes, &mut cursor)?;
    if bit_width as u32 > 128 {
        return Err(corrupt("BITPACK_FOR bit width out of range"));
    }
    let bit_width = bit_width as u8;
    let exceptions = read_exceptions(bytes, &mut cursor, width, rows)?;
    let need = packed_len(rows, bit_width)?;
    let packed = bytes
        .get(cursor..)
        .ok_or_else(|| corrupt("truncated BITPACK_FOR stream"))?;
    if packed.len() != need {
        return Err(corrupt(format!(
            "BITPACK_FOR packed length {} != expected {need}",
            packed.len()
        )));
    }
    let mask = width_mask(width);
    let mut reader = BitReader::new(packed);
    let mut out = Vec::with_capacity(
        rows.checked_mul(width)
            .ok_or_else(|| corrupt("BITPACK_FOR output length overflow"))?,
    );
    let mut exc_iter = exceptions.iter().peekable();
    for i in 0..rows {
        let delta = reader.get(bit_width)?;
        let value = bias.wrapping_add(delta) & mask;
        let value = if exc_iter.peek().is_some_and(|(pos, _)| *pos as usize == i) {
            match exc_iter.next() {
                Some((_, raw)) => *raw,
                None => return Err(corrupt("exception iterator exhausted")),
            }
        } else {
            value
        };
        put_word(&mut out, value, width);
    }
    reader.finish()?;
    Ok(out)
}
