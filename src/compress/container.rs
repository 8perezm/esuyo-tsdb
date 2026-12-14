//! `<col>.cz` block container: framing, block directory, CRC-32C and raw fallback.
//!
//! Normative layout (design §4.3), all integers little-endian:
//!
//! ```text
//! 0       8     magic "ESUYOCL1"
//! 8       4     format_version = 1
//! 12      4     codec_id
//! 16      8     row_count
//! 24      4     block_rows
//! 28      4     block_count = ceil(row_count / block_rows)
//! 32      32    reserved (zero)
//! 64      20*B  {offset u64, len u32, rows u32, crc32c u32}
//! 64+20*B ...   blocks, each 4-byte aligned
//! ```
//!
//! Each block is self-contained (design §3.4), so any block can be decoded
//! independently. Every length and offset is cross-checked against the actual
//! file size before use: a tiny file cannot claim a huge row count, and a
//! corrupt directory cannot drive an unbounded allocation.

use std::fs::File;
use std::io::{Read, Write};
use std::path::Path;

use crate::error::Result;

use super::bits::{u32_to, u64_to, unique_nonce};
use super::{corrupt, CodecId, CONTAINER_MAGIC, FORMAT_VERSION, MAX_BLOCK_ROWS};

const HEADER_LEN: usize = 64;
const ENTRY_LEN: usize = 20;
const RESERVED_LEN: usize = 32;

/// One validated block-directory entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockEntry {
    /// Absolute byte offset of this block in the container.
    pub offset: usize,
    /// Length of the encoded block in bytes.
    pub len: usize,
    /// Rows covered by this block.
    pub rows: u32,
    /// CRC-32C of exactly these `len` bytes.
    pub crc32c: u32,
}

impl BlockEntry {
    /// Already-validated bytes; returns an empty slice only if called on a
    /// different container than the one used at parse time (defensive).
    pub fn bytes<'a>(&self, file: &'a [u8]) -> &'a [u8] {
        file.get(self.offset..self.offset.saturating_add(self.len))
            .unwrap_or(&[])
    }
}

/// A parsed container, borrowing its source bytes. Parsing is total: any
/// failure is a [`crate::Error::CorruptColumnFile`], never a panic.
#[derive(Debug)]
pub struct Container<'a> {
    bytes: &'a [u8],
    codec: CodecId,
    row_count: u64,
    block_rows: u32,
    blocks: Vec<BlockEntry>,
}

impl<'a> Container<'a> {
    /// Parse and fully validate a container image without decoding any block.
    pub fn parse(bytes: &'a [u8]) -> Result<Self> {
        if bytes.len() < HEADER_LEN {
            return Err(corrupt("truncated .cz header"));
        }
        if bytes.get(0..8) != Some(CONTAINER_MAGIC.as_slice()) {
            return Err(corrupt("bad .cz magic"));
        }
        let mut cursor = 8usize;
        let version = take_u32(bytes, &mut cursor)?;
        if version != FORMAT_VERSION {
            return Err(corrupt(format!("unknown .cz version {version}")));
        }
        let codec = CodecId::from_u32(take_u32(bytes, &mut cursor)?)?;
        if codec == CodecId::Raw {
            return Err(corrupt("RAW codec has no .cz container"));
        }
        let row_count = take_u64(bytes, &mut cursor)?;
        let block_rows = take_u32(bytes, &mut cursor)?;
        let block_count = take_u32(bytes, &mut cursor)? as usize;
        if block_rows == 0 || !block_rows.is_power_of_two() || block_rows > MAX_BLOCK_ROWS {
            return Err(corrupt(format!("invalid .cz block_rows {block_rows}")));
        }
        if bytes
            .get(cursor..cursor + RESERVED_LEN)
            .is_none_or(|r| r.iter().any(|&b| b != 0))
        {
            return Err(corrupt("non-zero reserved bytes in .cz header"));
        }
        let expected_blocks = div_ceil_u64(row_count, block_rows as u64)?;
        if expected_blocks != block_count as u64 {
            return Err(corrupt(format!(
                ".cz block count {} != expected {expected_blocks}",
                block_count
            )));
        }
        // The directory occupies real bytes in this file, so a small file can
        // only ever declare a small row count. This is the anti-allocation
        // guard: no field can make us reserve more than the file justifies.
        let max_rows = (block_count as u64)
            .checked_mul(block_rows as u64)
            .ok_or_else(|| corrupt("block count overflow"))?;
        if row_count > max_rows {
            return Err(corrupt(".cz row count exceeds directory capacity"));
        }
        let dir_end = HEADER_LEN
            .checked_add(
                block_count
                    .checked_mul(ENTRY_LEN)
                    .ok_or_else(|| corrupt("directory overflow"))?,
            )
            .ok_or_else(|| corrupt("directory overflow"))?;
        if dir_end > bytes.len() {
            return Err(corrupt("truncated .cz block directory"));
        }

        let mut blocks = Vec::with_capacity(block_count);
        let mut prev_end = dir_end;
        for i in 0..block_count {
            let start = HEADER_LEN + i * ENTRY_LEN;
            let offset = usize::try_from(read_u64(bytes, start)?)
                .map_err(|_| corrupt("block offset does not fit usize"))?;
            let len = read_u32(bytes, start + 8)? as usize;
            let rows = read_u32(bytes, start + 12)?;
            let crc = read_u32(bytes, start + 16)?;
            let expected_rows = expected_block_rows(row_count, block_rows as u64, i)?;
            if u64::from(rows) != expected_rows {
                return Err(corrupt(format!(
                    "block {i} rows {rows} != expected {expected_rows}"
                )));
            }
            if len == 0 && rows > 0 {
                return Err(corrupt(format!(
                    "block {i} has zero length but {rows} rows"
                )));
            }
            if offset % 4 != 0 || offset < dir_end {
                return Err(corrupt(format!(
                    "block {i} offset not aligned/after directory"
                )));
            }
            let end = offset
                .checked_add(len)
                .ok_or_else(|| corrupt("block offset overflow"))?;
            if end > bytes.len() || offset < prev_end {
                return Err(corrupt(format!("block {i} out of bounds or overlapping")));
            }
            if bytes
                .get(prev_end..offset)
                .is_some_and(|pad| pad.iter().any(|&b| b != 0))
            {
                return Err(corrupt(format!(
                    "non-zero alignment padding before block {i}"
                )));
            }
            let body = bytes
                .get(offset..end)
                .ok_or_else(|| corrupt("block slice out of bounds"))?;
            let actual_crc = crate::repl::log::crc32c(body);
            if actual_crc != crc {
                return Err(corrupt(format!(
                    "block {i} CRC-32C {actual_crc:#010x} != {crc:#010x}"
                )));
            }
            prev_end = end;
            blocks.push(BlockEntry {
                offset,
                len,
                rows,
                crc32c: crc,
            });
        }
        // Up to three zero bytes of 4-byte alignment padding close the file.
        // Any other trailing byte is damage (a flip there must not go unseen).
        let tail = bytes.get(prev_end..).unwrap_or(&[]);
        if tail.len() > 3 || tail.iter().any(|&b| b != 0) {
            return Err(corrupt("trailing bytes after last .cz block"));
        }

        Ok(Self {
            bytes,
            codec,
            row_count,
            block_rows,
            blocks,
        })
    }

    pub fn codec(&self) -> CodecId {
        self.codec
    }
    pub fn rows(&self) -> u64 {
        self.row_count
    }
    pub fn block_rows(&self) -> u32 {
        self.block_rows
    }
    pub fn blocks(&self) -> &[BlockEntry] {
        &self.blocks
    }
    pub fn bytes(&self) -> &'a [u8] {
        self.bytes
    }

    /// Decode every block in order into `out`. `expected_rows` must be the
    /// manifest's declared physical row count (R1); a mismatch is an error.
    pub fn decode_into(&self, width: usize, expected_rows: u64, out: &mut Vec<u8>) -> Result<()> {
        if width == 0 || width > 16 {
            return Err(corrupt("invalid column width"));
        }
        if self.row_count != expected_rows {
            return Err(corrupt(format!(
                "container rows {} != manifest rows {expected_rows}",
                self.row_count
            )));
        }
        for (i, block) in self.blocks.iter().enumerate() {
            let rows = block.rows as usize;
            let bytes = super::bits::decode_block(self.codec, block.bytes(self.bytes), width, rows)
                .map_err(|e| corrupt(format!("block {i}: {e}")))?;
            let need = rows
                .checked_mul(width)
                .ok_or_else(|| corrupt("block output length overflow"))?;
            if bytes.len() != need {
                return Err(corrupt(format!("block {i} decoded length mismatch")));
            }
            out.extend_from_slice(&bytes);
        }
        Ok(())
    }
}

/// Rows in block `i`.
fn expected_block_rows(row_count: u64, block_rows: u64, i: usize) -> Result<u64> {
    let start = (i as u64)
        .checked_mul(block_rows)
        .ok_or_else(|| corrupt("block index overflow"))?;
    if start >= row_count {
        return Err(corrupt("directory has an empty block"));
    }
    Ok((row_count - start).min(block_rows))
}

/// `ceil(a / b)` with checked arithmetic (`b > 0`).
fn div_ceil_u64(a: u64, b: u64) -> Result<u64> {
    if b == 0 {
        return Err(corrupt("division by zero in block count"));
    }
    Ok(a.div_ceil(b))
}

/// Build a complete container for one column.
///
/// `raw` must be exactly `row_count × width` little-endian bytes. Blocks are
/// encoded independently and padded to 4-byte boundaries; all padding is
/// zeroed so re-encoding is byte-identical (§8.3).
pub fn build(
    codec: CodecId,
    block_rows: u32,
    row_count: u64,
    width: usize,
    raw: &[u8],
    sentinel: Option<u128>,
) -> Result<Vec<u8>> {
    if codec == CodecId::Raw {
        return Err(corrupt("RAW has no .cz container"));
    }
    if width == 0 || width > 16 {
        return Err(corrupt("invalid column width"));
    }
    if block_rows == 0 || !block_rows.is_power_of_two() || block_rows > MAX_BLOCK_ROWS {
        return Err(corrupt("invalid block_rows"));
    }
    let expected_bytes = usize::try_from(
        row_count
            .checked_mul(width as u64)
            .ok_or_else(|| corrupt("column byte length overflow"))?,
    )
    .map_err(|_| corrupt("column byte length does not fit usize"))?;
    if raw.len() != expected_bytes {
        return Err(corrupt("raw column length mismatch"));
    }
    let block_count = div_ceil_u64(row_count, block_rows as u64)? as usize;

    let mut encoded = Vec::with_capacity(block_count);
    let mut rows_per_block = Vec::with_capacity(block_count);
    for i in 0..block_count {
        // `start` is a BYTE offset: block i covers rows [i*block_rows, ...).
        let start = i
            .checked_mul(block_rows as usize)
            .and_then(|r| r.checked_mul(width))
            .ok_or_else(|| corrupt("block start overflow"))?;
        let rows = (expected_bytes - start).min(
            block_rows
                .checked_mul(width as u32)
                .ok_or_else(|| corrupt("block byte length overflow"))? as usize,
        ) / width;
        rows_per_block.push(rows);
        encoded.push(super::bits::encode_block(
            codec,
            &raw[start..start + rows * width],
            width,
            rows,
            sentinel,
        )?);
    }

    let dir_end = HEADER_LEN
        .checked_add(
            block_count
                .checked_mul(ENTRY_LEN)
                .ok_or_else(|| corrupt("directory overflow"))?,
        )
        .ok_or_else(|| corrupt("directory overflow"))?;
    let mut offsets = Vec::with_capacity(block_count);
    let mut next = dir_end;
    for (i, block) in encoded.iter().enumerate() {
        if block.len() > u32::MAX as usize {
            return Err(corrupt("encoded block too large"));
        }
        if block.is_empty() && rows_per_block[i] > 0 {
            return Err(corrupt("zero-length block with rows"));
        }
        offsets.push(next);
        next = next
            .checked_add(block.len())
            .and_then(|n| n.checked_add(3))
            .map(|n| n & !3)
            .ok_or_else(|| corrupt("container size overflow"))?;
    }

    let mut out = Vec::with_capacity(next);
    out.extend_from_slice(CONTAINER_MAGIC);
    u32_to(&mut out, FORMAT_VERSION);
    u32_to(&mut out, codec.as_u32());
    u64_to(&mut out, row_count);
    u32_to(&mut out, block_rows);
    u32_to(&mut out, block_count as u32);
    out.extend(std::iter::repeat_n(0u8, RESERVED_LEN));
    debug_assert_eq!(out.len(), HEADER_LEN);

    for (i, block) in encoded.iter().enumerate() {
        let rows = (row_count - i as u64 * block_rows as u64).min(block_rows as u64);
        u64_to(&mut out, offsets[i] as u64);
        u32_to(&mut out, block.len() as u32);
        u32_to(&mut out, rows as u32);
        u32_to(&mut out, crate::repl::log::crc32c(block));
        debug_assert_eq!(out.len(), HEADER_LEN + (i + 1) * ENTRY_LEN);
    }
    for block in &encoded {
        out.extend_from_slice(block);
        while out.len() % 4 != 0 {
            out.push(0);
        }
    }
    debug_assert_eq!(out.len(), next);
    Ok(out)
}

/// Atomically write a complete `<col>.cz` image (temp + fsync + rename). The
/// caller supplies the bytes from [`build`]; this module never patches a
/// committed generation in place (I7).
pub fn write_file(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension(format!("cz-tmp-{}-{}", std::process::id(), unique_nonce()));
    {
        let mut file = File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// Read a container file into memory. Parsing stays separate so the caller
/// controls the buffer lifetime and can validate before decoding.
pub fn read_file(path: &Path) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?.read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn read_u32(bytes: &[u8], off: usize) -> Result<u32> {
    let s = bytes
        .get(
            off..off
                .checked_add(4)
                .ok_or_else(|| corrupt("offset overflow"))?,
        )
        .ok_or_else(|| corrupt("truncated u32 in .cz directory"))?;
    Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

fn read_u64(bytes: &[u8], off: usize) -> Result<u64> {
    let s = bytes
        .get(
            off..off
                .checked_add(8)
                .ok_or_else(|| corrupt("offset overflow"))?,
        )
        .ok_or_else(|| corrupt("truncated u64 in .cz directory"))?;
    Ok(u64::from_le_bytes([
        s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
    ]))
}

fn take_u32(bytes: &[u8], cursor: &mut usize) -> Result<u32> {
    let value = read_u32(bytes, *cursor)?;
    *cursor += 4;
    Ok(value)
}

fn take_u64(bytes: &[u8], cursor: &mut usize) -> Result<u64> {
    let value = read_u64(bytes, *cursor)?;
    *cursor += 8;
    Ok(value)
}
