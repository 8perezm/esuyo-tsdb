//! Codec 3 (`DELTA_BITPACK`) for timestamps and monotone integers.
//!
//! Block layout: `[base width][bit_width u16][delta_count u32][exceptions]
//! [packed deltas]`. Deltas are modular `u128` differences masked to the
//! column width, so decreasing sequences also round-trip; a monotone day of
//! nanosecond timestamps packs into a handful of bits. NULL sentinels are
//! excluded from the delta range via the shared exception list, and the raw
//! value is used as the prefix-sum predecessor for the following row.

use crate::error::Result;

use super::bits::{
    bits_for, packed_len, put_word, read_exceptions, take_u16, take_u32, width_mask, word_at,
    BitReader, BitWriter,
};
use super::corrupt;

pub(crate) fn encode_delta_bitpack(
    raw: &[u8],
    width: usize,
    rows: usize,
    sentinel: Option<u128>,
) -> Result<Vec<u8>> {
    let mask = width_mask(width);
    let words: Vec<u128> = (0..rows)
        .map(|i| word_at(raw, i * width, width))
        .collect::<Result<_>>()?;
    let base = words.first().copied().unwrap_or(0);

    let mut exceptions = Vec::new();
    let mut deltas = Vec::with_capacity(rows);
    let mut max_delta = 0u128;
    let mut prev = base;
    for (i, &value) in words.iter().enumerate() {
        if sentinel == Some(value) {
            exceptions.push((i as u32, value));
            deltas.push(0u128);
        } else {
            let delta = value.wrapping_sub(prev) & mask;
            max_delta = max_delta.max(delta);
            deltas.push(delta);
        }
        prev = value;
    }
    let bit_width = bits_for(max_delta);

    let mut out = Vec::with_capacity(width + 2 + 4 + exceptions.len() * (4 + width) + rows / 8 + 1);
    put_word(&mut out, base, width);
    super::bits::u16_to(&mut out, bit_width as u16);
    super::bits::u32_to(&mut out, rows as u32);
    super::bits::write_exceptions(&mut out, &exceptions, width);
    let mut writer = BitWriter::new();
    for &delta in &deltas {
        writer.put(delta, bit_width)?;
    }
    out.extend_from_slice(&writer.finish());
    Ok(out)
}

pub(crate) fn decode_delta_bitpack(bytes: &[u8], width: usize, rows: usize) -> Result<Vec<u8>> {
    let mut cursor = 0usize;
    let base = word_at(bytes, cursor, width)?;
    cursor += width;
    let bit_width = take_u16(bytes, &mut cursor)?;
    if u32::from(bit_width) > 128 {
        return Err(corrupt("DELTA_BITPACK bit width out of range"));
    }
    let delta_count = take_u32(bytes, &mut cursor)? as usize;
    if delta_count != rows {
        return Err(corrupt(format!(
            "DELTA_BITPACK delta count {delta_count} != block rows {rows}"
        )));
    }
    let exceptions = read_exceptions(bytes, &mut cursor, width, rows)?;
    let bit_width = bit_width as u8;
    let need = packed_len(rows, bit_width)?;
    let packed = bytes
        .get(cursor..)
        .ok_or_else(|| corrupt("truncated DELTA_BITPACK stream"))?;
    if packed.len() != need {
        return Err(corrupt(format!(
            "DELTA_BITPACK packed length {} != expected {need}",
            packed.len()
        )));
    }
    let mask = width_mask(width);
    let mut reader = BitReader::new(packed);
    let mut out = Vec::with_capacity(
        rows.checked_mul(width)
            .ok_or_else(|| corrupt("DELTA_BITPACK output length overflow"))?,
    );
    let mut exc_iter = exceptions.iter().peekable();
    let mut prev = base;
    for i in 0..rows {
        let delta = reader.get(bit_width)?;
        let mut value = prev.wrapping_add(delta) & mask;
        if exc_iter.peek().is_some_and(|(pos, _)| *pos as usize == i) {
            value = match exc_iter.next() {
                Some((_, raw)) => *raw,
                None => return Err(corrupt("exception iterator exhausted")),
            };
        }
        put_word(&mut out, value, width);
        prev = value;
    }
    reader.finish()?;
    Ok(out)
}
