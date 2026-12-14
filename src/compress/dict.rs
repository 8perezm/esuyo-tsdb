//! Codec 4 (`DICT_BITPACK`) for symbols.
//!
//! Block layout: `[dict_len u32][sorted distinct raw words][bit_width u16]
//! [exceptions][packed indexes]`. The dictionary is sorted by raw unsigned bit
//! pattern, so it is deterministic (§8.3) and decode yields the original `u32`
//! global ids — the shared dictionary is never renumbered (design §3.2).
//! `SYMBOL_NULL` rows go into the exception list instead of the dictionary.

use crate::error::Result;

use super::bits::{
    bits_for, packed_len, put_word, read_exceptions, take_u16, take_u32, word_at, BitReader,
    BitWriter,
};
use super::corrupt;

pub(crate) fn encode_dict_bitpack(
    raw: &[u8],
    width: usize,
    rows: usize,
    sentinel: Option<u128>,
) -> Result<Vec<u8>> {
    let words: Vec<u128> = (0..rows)
        .map(|i| word_at(raw, i * width, width))
        .collect::<Result<_>>()?;
    let mut exceptions = Vec::new();
    let mut dict = Vec::with_capacity(rows);
    for (i, &value) in words.iter().enumerate() {
        if sentinel == Some(value) {
            exceptions.push((i as u32, value));
        } else if dict.last() != Some(&value) {
            // Input iteration preserves first-seen order; sort+dedup below
            // makes the result independent of any hash iteration order.
            dict.push(value);
        }
    }
    dict.sort_unstable();
    dict.dedup();

    let dict_len = dict.len();
    if dict_len > u32::MAX as usize || dict_len > rows {
        return Err(corrupt("dictionary too large"));
    }
    let bit_width = if dict_len == 0 {
        0
    } else {
        bits_for((dict_len - 1) as u128)
    };

    let mut out = Vec::with_capacity(4 + dict_len * width + 2 + rows / 8 + 1);
    super::bits::u32_to(&mut out, dict_len as u32);
    for &value in &dict {
        put_word(&mut out, value, width);
    }
    super::bits::u16_to(&mut out, bit_width as u16);
    super::bits::write_exceptions(&mut out, &exceptions, width);

    let mut writer = BitWriter::new();
    for &value in &words {
        let idx = if sentinel == Some(value) {
            0
        } else {
            dict.binary_search(&value)
                .map_err(|_| corrupt("symbol not in dictionary"))? as u128
        };
        writer.put(idx, bit_width)?;
    }
    out.extend_from_slice(&writer.finish());
    Ok(out)
}

pub(crate) fn decode_dict_bitpack(bytes: &[u8], width: usize, rows: usize) -> Result<Vec<u8>> {
    let mut cursor = 0usize;
    let dict_len = take_u32(bytes, &mut cursor)? as usize;
    if dict_len > rows {
        return Err(corrupt("DICT_BITPACK dictionary larger than block"));
    }
    let mut dict = Vec::with_capacity(dict_len);
    for _ in 0..dict_len {
        let value = word_at(bytes, cursor, width)?;
        cursor = cursor
            .checked_add(width)
            .ok_or_else(|| corrupt("cursor overflow"))?;
        if dict.last().is_some_and(|&prev| prev >= value) {
            return Err(corrupt("DICT_BITPACK dictionary not strictly increasing"));
        }
        dict.push(value);
    }
    let raw_bit_width = take_u16(bytes, &mut cursor)?;
    let expected_width = if dict_len == 0 {
        0
    } else {
        bits_for((dict_len - 1) as u128) as u16
    };
    if raw_bit_width != expected_width {
        return Err(corrupt(format!(
            "DICT_BITPACK bit width {} != expected {expected_width}",
            raw_bit_width
        )));
    }
    let exceptions = read_exceptions(bytes, &mut cursor, width, rows)?;
    if dict_len == 0 && exceptions.len() != rows {
        return Err(corrupt("empty dictionary with non-exception rows"));
    }
    let bit_width = raw_bit_width as u8;
    let need = packed_len(rows, bit_width)?;
    let packed = bytes
        .get(cursor..)
        .ok_or_else(|| corrupt("truncated DICT_BITPACK stream"))?;
    if packed.len() != need {
        return Err(corrupt(format!(
            "DICT_BITPACK packed length {} != expected {need}",
            packed.len()
        )));
    }
    let mut reader = BitReader::new(packed);
    let mut out = Vec::with_capacity(
        rows.checked_mul(width)
            .ok_or_else(|| corrupt("DICT_BITPACK output length overflow"))?,
    );
    let mut exc_iter = exceptions.iter().peekable();
    for i in 0..rows {
        let idx = reader.get(bit_width)? as usize;
        let value = if exc_iter.peek().is_some_and(|(pos, _)| *pos as usize == i) {
            match exc_iter.next() {
                Some((_, raw)) => *raw,
                None => return Err(corrupt("exception iterator exhausted")),
            }
        } else {
            match dict.get(idx) {
                Some(&value) => value,
                None => return Err(corrupt("DICT_BITPACK index out of range")),
            }
        };
        put_word(&mut out, value, width);
    }
    reader.finish()?;
    Ok(out)
}
