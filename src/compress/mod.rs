//! Self-contained column-compression foundation.
//!
//! This module deliberately has **no** integration with the read path, sealing,
//! replication or recovery. It provides pure, deterministic primitives:
//!
//! * per-column codecs ([`CodecId`], [`bitpack`], [`delta`], [`dict`], [`lz4`]),
//! * self-contained 65,536-row blocks with CRC-32C and a raw fallback
//!   ([`container`]),
//! * the `.compression` manifest with strict parsing and checksums
//!   ([`manifest`]), and
//! * the recommended owner defaults ([`SuiteConfig`], [`DEFAULT_SUITE`]).
//!
//! All decode entry points are total: malformed/truncated/bit-flipped input
//! returns [`crate::Error::CorruptColumnFile`] and never panics, allocates from
//! an untrusted length without a cross-check, or returns wrong bytes.

pub mod bitpack;
pub mod bits;
pub mod container;
pub mod delta;
pub mod dict;
pub mod lz4;
pub mod manifest;
#[cfg(test)]
mod tests;

use crate::error::{Error, Result};
use crate::types::ColumnType;

/// Magic at byte 0 of a `<col>.cz` container.
pub const CONTAINER_MAGIC: &[u8; 8] = b"ESUYOCL1";
/// Container format version (design §4.3).
pub const FORMAT_VERSION: u32 = 1;
/// Codec suite version (design §3.3 / decision D13). Bump on any change to a
/// codec's encoded representation; decoders refuse unknown suites.
pub const SUITE_VERSION: u32 = 1;
/// Decision D3: rows per block (4 per `CHUNK_ROWS = 262_144`).
pub const DEFAULT_BLOCK_ROWS: u32 = 65_536;
/// Highest accepted block size. Bounds per-block decode buffers independently
/// of what an untrusted header claims.
pub const MAX_BLOCK_ROWS: u32 = 1_048_576;
/// Decision D10: columns smaller than this are left RAW.
pub const DEFAULT_MIN_BYTES: u64 = 1_048_576;
/// Decision D10: RAW if the best payload is at least this percent of the raw
/// byte count (95% ⇒ no expansion beyond a 5% saving).
pub const DEFAULT_RAW_FALLBACK_PERCENT: u8 = 95;
/// Name of the manifest inside a generation (design §4.1).
pub const MANIFEST_FILE_NAME: &str = ".compression";
/// Suffix of an encoded column file (design §4.1).
pub const CONTAINER_SUFFIX: &str = ".cz";

/// Manifest file name for a column's encoded container (escaped
/// stem, see `crate::types::column_file_name`, #565/#566).
pub fn cz_file_name(column: &str) -> String {
    format!(
        "{}{CONTAINER_SUFFIX}",
        crate::types::column_file_name(column)
    )
}

/// Stable codec identifiers from design §4.4. The numeric values are part of
/// the on-disk and WAL contract and must never be renumbered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u32)]
pub enum CodecId {
    /// No container; the flat `<col>` file is used unchanged.
    Raw = 0,
    /// All values in a block are bit-identical (including all-NULL blocks).
    Const = 1,
    /// Frame-of-reference plus bit-packing, with sorted raw-value exceptions.
    BitPackFor = 2,
    /// Per-block base plus bit-packed deltas, with exceptions.
    DeltaBitPack = 3,
    /// Sorted value dictionary plus bit-packed indexes, with exceptions.
    DictBitPack = 4,
    /// LZ4 block over the raw little-endian bytes (bitwise transport).
    Lz4Block = 5,
}

impl CodecId {
    /// All ids understood by this suite (id 6 is reserved for a deferred zstd
    /// tier, design §4.4, and is intentionally absent).
    pub const ALL: [CodecId; 6] = [
        CodecId::Raw,
        CodecId::Const,
        CodecId::BitPackFor,
        CodecId::DeltaBitPack,
        CodecId::DictBitPack,
        CodecId::Lz4Block,
    ];

    /// Parse a numeric id; unknown ids are a hard error (invariant I8).
    pub fn from_u32(id: u32) -> Result<Self> {
        match id {
            0 => Ok(CodecId::Raw),
            1 => Ok(CodecId::Const),
            2 => Ok(CodecId::BitPackFor),
            3 => Ok(CodecId::DeltaBitPack),
            4 => Ok(CodecId::DictBitPack),
            5 => Ok(CodecId::Lz4Block),
            other => Err(corrupt(format!("unknown codec id {other}"))),
        }
    }

    /// On-disk numeric value.
    pub fn as_u32(self) -> u32 {
        self as u32
    }

    /// Short human-readable name (used in manifests and metrics).
    pub fn name(self) -> &'static str {
        match self {
            CodecId::Raw => "RAW",
            CodecId::Const => "CONST",
            CodecId::BitPackFor => "BITPACK_FOR",
            CodecId::DeltaBitPack => "DELTA_BITPACK",
            CodecId::DictBitPack => "DICT_BITPACK",
            CodecId::Lz4Block => "LZ4_BLOCK",
        }
    }
}

/// Manifest per-column flag bits (design §4.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ColumnFlags {
    /// The block stream contains a NULL-exception list.
    pub null_exceptions: bool,
    /// Every value in the column is identical (CONST).
    pub all_equal: bool,
}

impl ColumnFlags {
    /// Pack into the manifest's `flags` integer. Bits 2..31 are reserved and
    /// rejected on parse.
    pub fn to_bits(self) -> u32 {
        (u32::from(self.null_exceptions)) | (u32::from(self.all_equal) << 1)
    }

    /// Unpack a manifest `flags` integer, rejecting reserved bits.
    pub fn from_bits(bits: u32) -> Result<Self> {
        if bits & !0b11 != 0 {
            return Err(corrupt(format!("reserved codec flags set: {bits:#x}")));
        }
        Ok(Self {
            null_exceptions: bits & 1 != 0,
            all_equal: bits & 2 != 0,
        })
    }
}

/// Frozen codec parameters (decision D13). A change to any encoding constant
/// requires a new [`SUITE_VERSION`] and a new `plan_id` at the replication
/// layer; nothing here is chosen by clock, hash iteration or CPU features.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SuiteConfig {
    /// Must equal [`SUITE_VERSION`]; unknown versions are refused on decode.
    pub suite: u32,
    /// Rows per self-contained block (power of two, ≤ [`MAX_BLOCK_ROWS`]).
    pub block_rows: u32,
    /// Decision D10: skip columns below this raw byte count.
    pub min_bytes: u64,
    /// Decision D10: RAW when the best payload is at least this percent of raw.
    pub raw_fallback_percent: u8,
}

impl Default for SuiteConfig {
    fn default() -> Self {
        DEFAULT_SUITE
    }
}

/// Recommended owner defaults: suite 1, 65,536-row blocks, 1 MiB minimum and
/// a 95% raw-fallback threshold (decisions D2/D3/D10/D13).
pub const DEFAULT_SUITE: SuiteConfig = SuiteConfig {
    suite: SUITE_VERSION,
    block_rows: DEFAULT_BLOCK_ROWS,
    min_bytes: DEFAULT_MIN_BYTES,
    raw_fallback_percent: DEFAULT_RAW_FALLBACK_PERCENT,
};

impl SuiteConfig {
    /// Validate the config before encoding or decoding.
    pub fn validate(&self) -> Result<()> {
        if self.suite != SUITE_VERSION {
            return Err(corrupt(format!(
                "unknown codec suite {} (this binary knows {SUITE_VERSION})",
                self.suite
            )));
        }
        if self.block_rows == 0
            || !self.block_rows.is_power_of_two()
            || self.block_rows > MAX_BLOCK_ROWS
        {
            return Err(corrupt(format!("invalid block_rows {}", self.block_rows)));
        }
        if self.raw_fallback_percent > 100 {
            return Err(corrupt(format!(
                "invalid raw fallback percent {}",
                self.raw_fallback_percent
            )));
        }
        Ok(())
    }
}

/// Result of encoding one column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EncodedColumn {
    /// The column stays a flat raw file; no `<col>.cz` is written.
    Raw,
    /// The column is a self-describing container plus its manifest metadata.
    Encoded {
        codec: CodecId,
        flags: ColumnFlags,
        /// Complete `<col>.cz` bytes (header, directory and blocks).
        container: Vec<u8>,
    },
}

impl EncodedColumn {
    /// Declared payload length for a manifest line (0 for RAW, §4.2).
    pub fn payload_len(&self) -> usize {
        match self {
            EncodedColumn::Raw => 0,
            EncodedColumn::Encoded { container, .. } => container.len(),
        }
    }
}

/// Build a standard "damaged file" error. Kept in one place so every malformed
/// header, CRC mismatch or out-of-range field uses the loud-failure family
/// required by invariant I8.
pub(crate) fn corrupt(msg: impl Into<String>) -> Error {
    Error::CorruptColumnFile(msg.into())
}

/// Unsigned bit pattern of a type's NULL sentinel, if it has one. Values are
/// compared bitwise so decoding is bit-identical for every float NaN payload
/// and every integer extreme (I3).
pub fn null_sentinel(ty: ColumnType, width: usize) -> Option<u128> {
    match (ty, width) {
        (ColumnType::Bool, _) => None,
        (ColumnType::Short, 2) => Some(i16::MIN as u16 as u128),
        (ColumnType::Int, 4) => Some(i32::MIN as u32 as u128),
        (ColumnType::Long, 8) | (ColumnType::Timestamp, 8) => Some(i64::MIN as u64 as u128),
        (ColumnType::Real, 4) => Some(crate::types::REAL_NULL_BITS as u128),
        (ColumnType::Float, 8) => Some(f64::NAN.to_bits() as u128),
        (ColumnType::Symbol, 4) => Some(u32::MAX as u128),
        (ColumnType::Numeric, 8) => Some(i64::MIN as u64 as u128),
        (ColumnType::Numeric, 16) => Some(i128::MIN as u128),
        (ColumnType::Uuid, 16) => Some(0), // all-zero GUID, `UUID_NULL`
        _ => None,
    }
}

/// Types whose "null" is a whole-float NaN class rather than one bit pattern:
/// they are transported bitwise by LZ4 and never need an exception list.
fn bitwise_float(ty: ColumnType) -> bool {
    matches!(ty, ColumnType::Real | ColumnType::Float)
}

/// Codecs tried for a column, in the order recommended by design §3.2. The
/// caller picks the smallest encoded container; a codec that cannot represent
/// the block (e.g. CONST on varying data) simply reports an error.
fn candidates(ty: ColumnType) -> &'static [CodecId] {
    match ty {
        ColumnType::Bool => &[CodecId::Const, CodecId::BitPackFor],
        ColumnType::Short | ColumnType::Int => {
            &[CodecId::Const, CodecId::BitPackFor, CodecId::Lz4Block]
        }
        ColumnType::Long => &[
            CodecId::Const,
            CodecId::BitPackFor,
            CodecId::DeltaBitPack,
            CodecId::Lz4Block,
        ],
        ColumnType::Timestamp => &[
            CodecId::Const,
            CodecId::DeltaBitPack,
            CodecId::BitPackFor,
            CodecId::Lz4Block,
        ],
        ColumnType::Symbol => &[CodecId::Const, CodecId::DictBitPack, CodecId::BitPackFor],
        ColumnType::Real | ColumnType::Float => &[CodecId::Const, CodecId::Lz4Block],
        ColumnType::Numeric => &[
            CodecId::Const,
            CodecId::BitPackFor,
            CodecId::DeltaBitPack,
            CodecId::Lz4Block,
        ],
        ColumnType::Uuid => &[CodecId::Const, CodecId::Lz4Block],
    }
}

/// Encode one fixed-width column with per-column raw fallback (§3.4/D10).
///
/// `raw` is the flat little-endian column image; its length must be a multiple
/// of `width`. The chosen codec is a deterministic function of the values and
/// the frozen suite config, so two nodes encode identical bytes (§8.3).
pub fn encode_column(
    ty: ColumnType,
    width: usize,
    raw: &[u8],
    cfg: &SuiteConfig,
) -> Result<EncodedColumn> {
    cfg.validate()?;
    if width == 0 || width > 16 || !raw.len().is_multiple_of(width) {
        return Err(corrupt(format!(
            "raw column of {} bytes is not a multiple of width {width}",
            raw.len()
        )));
    }
    let rows = raw.len() / width;
    if (raw.len() as u64) < cfg.min_bytes {
        return Ok(EncodedColumn::Raw);
    }

    let sentinel = null_sentinel(ty, width);
    let mut best: Option<(usize, CodecId, Vec<u8>)> = None;
    for &codec in candidates(ty) {
        // Byte-oriented transport preserves every bit pattern of float NaNs;
        // they are deliberately not exception values (§3.2).
        let effective_sentinel = if bitwise_float(ty) || codec == CodecId::Lz4Block {
            None
        } else {
            sentinel
        };
        let built = match container::build(
            codec,
            cfg.block_rows,
            rows as u64,
            width,
            raw,
            effective_sentinel,
        ) {
            Ok(bytes) => bytes,
            Err(_) => continue, // e.g. CONST on varying data
        };
        if best.as_ref().is_none_or(|(n, _, _)| built.len() < *n) {
            best = Some((built.len(), codec, built));
        }
    }
    let Some((len, codec, built)) = best else {
        return Ok(EncodedColumn::Raw);
    };
    // Integer arithmetic avoids any float rounding at the 95% boundary.
    if (len as u128) * 100 >= (raw.len() as u128) * u128::from(cfg.raw_fallback_percent) {
        return Ok(EncodedColumn::Raw);
    }
    let flags = ColumnFlags {
        all_equal: codec == CodecId::Const,
        null_exceptions: codec != CodecId::Raw
            && codec != CodecId::Const
            && codec != CodecId::Lz4Block
            && sentinel.is_some_and(|s| bits::contains_word(raw, width, s)),
    };
    Ok(EncodedColumn::Encoded {
        codec,
        flags,
        container: built,
    })
}

/// Force one codec (used by tests and the micro-benchmark). No size-based raw
/// fallback is applied; `block_rows` must be valid for this suite.
pub fn encode_with_codec(
    codec: CodecId,
    block_rows: u32,
    width: usize,
    raw: &[u8],
    sentinel: Option<u128>,
) -> Result<Vec<u8>> {
    if width == 0 || width > 16 || !raw.len().is_multiple_of(width) {
        return Err(corrupt("raw column length/width mismatch"));
    }
    let cfg = SuiteConfig {
        block_rows,
        ..DEFAULT_SUITE
    };
    cfg.validate()?;
    container::build(
        codec,
        block_rows,
        (raw.len() / width) as u64,
        width,
        raw,
        sentinel,
    )
}

/// Decode an entire column from a `<col>.cz` image, sequentially.
///
/// `expected_rows` must come from the manifest (invariant R1), never from the
/// codec payload; a mismatch is a hard error. The returned bytes are exactly
/// the original little-endian column image.
pub fn decode_column(
    codec: CodecId,
    width: usize,
    expected_rows: u64,
    container: &[u8],
) -> Result<Vec<u8>> {
    if width == 0 || width > 16 {
        return Err(corrupt("invalid column width"));
    }
    let parsed = container::Container::parse(container)?;
    if parsed.codec() != codec {
        return Err(corrupt(format!(
            "manifest codec {:?} does not match container {:?}",
            codec,
            parsed.codec()
        )));
    }
    // Cross-check container rows against manifest rows BEFORE any
    // allocation sized by the declared counts: a crafted manifest with a
    // huge row count beside a small container must fail cheaply, never
    // reserve `rows × width` first (allocation-order hardening).
    if parsed.rows() != expected_rows {
        return Err(corrupt(format!(
            "container rows {} != manifest rows {expected_rows}",
            parsed.rows()
        )));
    }
    let expected_bytes = usize::try_from(
        expected_rows
            .checked_mul(width as u64)
            .ok_or_else(|| corrupt("column byte length overflow"))?,
    )
    .map_err(|_| corrupt("column byte length does not fit usize"))?;
    // Grow block-by-block inside `decode_into` (each block is independently
    // bounded by MAX_BLOCK_ROWS) instead of pre-reserving the full column.
    let mut out = Vec::new();
    parsed.decode_into(width, expected_rows, &mut out)?;
    if out.len() != expected_bytes {
        return Err(corrupt("decoded column length mismatch"));
    }
    Ok(out)
}

/// Parallel variant of [`decode_column`], splitting work across independent
/// blocks with `rayon` (design §3.1). Output ranges are disjoint and the
/// manifest row count still bounds the allocation up front.
pub fn decode_column_parallel(
    codec: CodecId,
    width: usize,
    expected_rows: u64,
    container: &[u8],
) -> Result<Vec<u8>> {
    if width == 0 || width > 16 {
        return Err(corrupt("invalid column width"));
    }
    let parsed = container::Container::parse(container)?;
    if parsed.codec() != codec {
        return Err(corrupt("manifest/container codec mismatch"));
    }
    // Cross-check before allocating (see `decode_column`): the parallel
    // path pre-sizes its output, so the rows must agree first.
    if parsed.rows() != expected_rows {
        return Err(corrupt(format!(
            "container rows {} != manifest rows {expected_rows}",
            parsed.rows()
        )));
    }
    let expected_bytes = usize::try_from(
        expected_rows
            .checked_mul(width as u64)
            .ok_or_else(|| corrupt("column byte length overflow"))?,
    )
    .map_err(|_| corrupt("column byte length does not fit usize"))?;
    // Pre-size the output with zeroes; each block writes its own disjoint
    // slice (the final block may be shorter), so no two rayon workers touch
    // the same byte and a short tail cannot be silently skipped.
    let mut out = vec![0u8; expected_bytes];
    let error = {
        let mut rest = out.as_mut_slice();
        let mut slices = Vec::with_capacity(parsed.blocks().len());
        for block in parsed.blocks() {
            let need = (block.rows as usize)
                .checked_mul(width)
                .ok_or_else(|| corrupt("block byte length overflow"))?;
            if need > rest.len() {
                return Err(corrupt("block row count exceeds manifest rows"));
            }
            let (head, tail) = rest.split_at_mut(need);
            slices.push(head);
            rest = tail;
        }
        if !rest.is_empty() {
            return Err(corrupt("decoded column length mismatch"));
        }
        let failures: Vec<Error> = slices
            .into_par_iter()
            .zip(parsed.blocks().par_iter())
            .enumerate()
            .filter_map(|(i, (dst, entry))| {
                let rows = entry.rows as usize;
                match bits::decode_block(codec, entry.bytes(parsed.bytes()), width, rows) {
                    Ok(bytes) => {
                        if bytes.len() != dst.len() {
                            Some(corrupt(format!("block {i} decoded length mismatch")))
                        } else {
                            dst.copy_from_slice(&bytes);
                            None
                        }
                    }
                    Err(e) => Some(e),
                }
            })
            .collect();
        failures.into_iter().next()
    };
    if let Some(e) = error {
        return Err(e);
    }
    Ok(out)
}

/// CRC-32C content fingerprint over a canonical manifest and its containers in
/// schema order (design §4.5, `codec_crc`). Used by the future layout v2 /
/// replication layer; this module only computes it, it does not touch `.layout`.
pub fn codec_crc(manifest_text: &str, containers: &[&[u8]]) -> u32 {
    let mut h = crate::ops::Crc32c::new();
    h.update(manifest_text.as_bytes());
    for bytes in containers {
        h.update(bytes);
    }
    h.finish()
}

/// Re-export for callers that only need the checksum helper.
pub use crate::repl::log::crc32c;

use rayon::prelude::*;
