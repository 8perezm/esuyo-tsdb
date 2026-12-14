//! `.compression` manifest: strict text format, checksums and file I/O.
//!
//! Normative form (design §4.2), with a correction documented in
//! `docs/design/COMPRESSION.md`: `header_crc32c` covers the C1 *fields* as
//! well as every C line, so a flipped digit in the declared suite, block size,
//! row count or column count is detected rather than silently reinterpreted.
//!
//! ```text
//! C1 <suite> <block_rows> <rows> <ncols> <header_crc32c_hex>
//! C <col_id> <codec_id> <flags> <decoded_len> <payload_len> <payload_crc32c_hex>
//! ```

use std::fs::File;
use std::io::{Read, Write};
use std::path::Path;

use crate::error::Result;

use super::{
    corrupt, crc32c, CodecId, ColumnFlags, EncodedColumn, SuiteConfig, MANIFEST_FILE_NAME,
    MAX_BLOCK_ROWS, SUITE_VERSION,
};

/// Maximum number of columns in a manifest; bounds parse allocations.
const MAX_COLUMNS: usize = 4096;

/// One `C` line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnLine {
    /// Stable column id from `.schema` v2 (or a positional id for v1).
    pub col_id: u32,
    pub codec: CodecId,
    pub flags: ColumnFlags,
    /// `rows × width`, declared (R1), never inferred from the payload.
    pub decoded_len: u64,
    /// `<col>.cz` length; 0 for RAW.
    pub payload_len: u64,
    /// CRC-32C over the whole container; 0 for RAW.
    pub payload_crc32c: u32,
}

impl ColumnLine {
    fn to_line(&self) -> String {
        format!(
            "C {} {} {} {} {} {:08x}",
            self.col_id,
            self.codec.as_u32(),
            self.flags.to_bits(),
            self.decoded_len,
            self.payload_len,
            self.payload_crc32c
        )
    }
}

/// Parsed and fully validated `.compression` manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub suite: u32,
    pub block_rows: u32,
    /// Declared physical row count (R1).
    pub rows: u64,
    pub columns: Vec<ColumnLine>,
    pub header_crc32c: u32,
}

impl Manifest {
    /// Build a manifest from encoded columns in schema order.
    pub fn from_columns(
        rows: u64,
        cfg: SuiteConfig,
        columns: &[(u32, EncodedColumn)],
        widths: &[usize],
    ) -> Result<Self> {
        cfg.validate()?;
        if columns.len() > MAX_COLUMNS {
            return Err(corrupt("too many columns"));
        }
        if widths.len() != columns.len() {
            return Err(corrupt("manifest width/column count mismatch"));
        }
        let mut lines = Vec::with_capacity(columns.len());
        for (i, &(col_id, ref encoded)) in columns.iter().enumerate() {
            let (codec, flags, payload_len, payload_crc32c) = match encoded {
                EncodedColumn::Raw => (CodecId::Raw, ColumnFlags::default(), 0u64, 0u32),
                EncodedColumn::Encoded {
                    codec,
                    flags,
                    container,
                } => (*codec, *flags, container.len() as u64, crc32c(container)),
            };
            lines.push(ColumnLine {
                col_id,
                codec,
                flags,
                decoded_len: rows
                    .checked_mul(widths[i] as u64)
                    .ok_or_else(|| corrupt("manifest decoded length overflow"))?,
                payload_len,
                payload_crc32c,
            });
        }
        let mut manifest = Self {
            suite: cfg.suite,
            block_rows: cfg.block_rows,
            rows,
            columns: lines,
            header_crc32c: 0,
        };
        manifest.validate(widths)?;
        manifest.header_crc32c = crc32c(manifest.canonical_body().as_bytes());
        Ok(manifest)
    }

    /// Validate every cross-field invariant (called on both write and read).
    pub fn validate(&self, widths: &[usize]) -> Result<()> {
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
            return Err(corrupt(format!(
                "invalid manifest block_rows {}",
                self.block_rows
            )));
        }
        if self.columns.len() > MAX_COLUMNS || self.columns.len() != widths.len() {
            return Err(corrupt("manifest column count mismatch"));
        }
        let mut last_id = None;
        for (i, (col, &width)) in self.columns.iter().zip(widths).enumerate() {
            if width == 0 || width > 16 {
                return Err(corrupt(format!("column {i} has invalid width {width}")));
            }
            if last_id.is_some_and(|prev| prev >= col.col_id) {
                return Err(corrupt("manifest column ids not strictly increasing"));
            }
            last_id = Some(col.col_id);
            let expected = self
                .rows
                .checked_mul(width as u64)
                .ok_or_else(|| corrupt("manifest decoded length overflow"))?;
            if col.decoded_len != expected {
                return Err(corrupt(format!(
                    "column {i} decoded_len {} != rows×width {expected}",
                    col.decoded_len
                )));
            }
            let has_exceptions = matches!(
                col.codec,
                CodecId::BitPackFor | CodecId::DeltaBitPack | CodecId::DictBitPack
            );
            if col.flags.all_equal != (col.codec == CodecId::Const) {
                return Err(corrupt(format!("column {i} all-equal flag/codec mismatch")));
            }
            if col.flags.null_exceptions && !has_exceptions {
                return Err(corrupt(format!(
                    "column {i} has illegal null-exception flag"
                )));
            }
            match col.codec {
                CodecId::Raw => {
                    if col.payload_len != 0 || col.payload_crc32c != 0 {
                        return Err(corrupt(format!("RAW column {i} carries a payload")));
                    }
                }
                _ => {
                    if col.payload_len == 0 && self.rows > 0 {
                        return Err(corrupt(format!("encoded column {i} has empty payload")));
                    }
                }
            }
        }
        Ok(())
    }

    /// Canonical CRC input: the C1 fields plus all C lines, joined by `\n`.
    pub(crate) fn canonical_body(&self) -> String {
        let mut lines = Vec::with_capacity(self.columns.len() + 1);
        lines.push(format!(
            "C1 {} {} {} {}",
            self.suite,
            self.block_rows,
            self.rows,
            self.columns.len()
        ));
        lines.extend(self.columns.iter().map(ColumnLine::to_line));
        lines.join("\n")
    }

    /// Exact canonical text, including the trailing newline.
    pub fn to_text(&self) -> String {
        let mut text = format!(
            "C1 {} {} {} {} {:08x}\n",
            self.suite,
            self.block_rows,
            self.rows,
            self.columns.len(),
            self.header_crc32c
        );
        for (i, col) in self.columns.iter().enumerate() {
            text.push_str(&col.to_line());
            if i + 1 < self.columns.len() {
                text.push('\n');
            }
        }
        if !self.columns.is_empty() {
            text.push('\n');
        }
        text
    }

    /// Strict parse. Non-canonical whitespace, extra tokens, unknown tags,
    /// unknown codecs/suites and any checksum mismatch are hard errors (I8).
    pub fn parse(text: &str) -> Result<Self> {
        if !text.ends_with('\n') || text.contains("\r") {
            return Err(corrupt(
                "manifest must use LF line endings and a trailing newline",
            ));
        }
        let lines: Vec<&str> = text[..text.len() - 1].split('\n').collect();
        let head: Vec<&str> = lines
            .first()
            .ok_or_else(|| corrupt("empty manifest"))?
            .split_whitespace()
            .collect();
        if head.len() != 6 || head[0] != "C1" {
            return Err(corrupt("malformed C1 header"));
        }
        let suite = parse_u32(head[1], "suite")?;
        let block_rows = parse_u32(head[2], "block_rows")?;
        let rows = parse_u64(head[3], "rows")?;
        let ncols = parse_u32(head[4], "ncols")? as usize;
        if ncols > MAX_COLUMNS || lines.len().saturating_sub(1) != ncols {
            return Err(corrupt("manifest column count mismatch"));
        }
        let header_crc32c = parse_hex(head[5], "header_crc32c")?;

        let mut columns = Vec::with_capacity(ncols);
        for line in &lines[1..] {
            let t: Vec<&str> = line.split_whitespace().collect();
            if t.len() != 7 || t[0] != "C" {
                return Err(corrupt("malformed C line"));
            }
            columns.push(ColumnLine {
                col_id: parse_u32(t[1], "col_id")?,
                codec: CodecId::from_u32(parse_u32(t[2], "codec_id")?)?,
                flags: ColumnFlags::from_bits(parse_u32(t[3], "flags")?)?,
                decoded_len: parse_u64(t[4], "decoded_len")?,
                payload_len: parse_u64(t[5], "payload_len")?,
                payload_crc32c: parse_hex(t[6], "payload_crc32c")?,
            });
        }
        let manifest = Self {
            suite,
            block_rows,
            rows,
            columns,
            header_crc32c,
        };
        let recomputed = crc32c(manifest.canonical_body().as_bytes());
        if recomputed != manifest.header_crc32c {
            return Err(corrupt(format!(
                "manifest header CRC {header_crc32c:#010x} != {recomputed:#010x}"
            )));
        }
        // Reject any non-canonical spelling (tabs, doubled spaces, uppercase
        // hex, leading zeros) so the on-disk form is a single immutable byte
        // sequence and re-encoding is byte-identical (§8.3).
        if manifest.to_text() != text {
            return Err(corrupt("non-canonical manifest text"));
        }
        Ok(manifest)
    }

    /// Read and parse `<dir>/.compression`. A missing file returns `Ok(None)`
    /// so callers can distinguish the raw path (I2) from corruption.
    pub fn read_from(dir: &Path) -> Result<Option<Self>> {
        let path = dir.join(MANIFEST_FILE_NAME);
        let mut text = String::new();
        match File::open(&path) {
            Ok(mut file) => {
                file.read_to_string(&mut text)?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        }
        Ok(Some(Self::parse(&text)?))
    }

    /// Atomically write `<dir>/.compression` (temp + fsync + rename + dir
    /// fsync), mirroring `atomic_write_current`. No existing file is touched.
    pub fn write_atomic(&self, dir: &Path) -> Result<()> {
        let text = self.to_text();
        let tmp = dir.join(format!(
            ".compression.tmp-{}-{}",
            std::process::id(),
            super::bits::unique_nonce()
        ));
        {
            let mut file = File::create(&tmp)?;
            file.write_all(text.as_bytes())?;
            file.sync_all()?;
        }
        let final_path = dir.join(MANIFEST_FILE_NAME);
        std::fs::rename(&tmp, &final_path)?;
        #[cfg(unix)]
        {
            if let Ok(dir_file) = File::open(dir) {
                let _ = dir_file.sync_all();
            }
        }
        Ok(())
    }
}

fn parse_u32(token: &str, what: &str) -> Result<u32> {
    token
        .parse::<u32>()
        .map_err(|_| corrupt(format!("invalid {what}: {token:?}")))
}

fn parse_u64(token: &str, what: &str) -> Result<u64> {
    token
        .parse::<u64>()
        .map_err(|_| corrupt(format!("invalid {what}: {token:?}")))
}

fn parse_hex(token: &str, what: &str) -> Result<u32> {
    if token.len() != 8
        || !token
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return Err(corrupt(format!("invalid {what} hex: {token:?}")));
    }
    u32::from_str_radix(token, 16).map_err(|_| corrupt(format!("invalid {what} hex: {token:?}")))
}
