use super::*;

pub(super) const TAG_BOOL: u8 = 0;
pub(super) const TAG_LONG: u8 = 1;
pub(super) const TAG_FLOAT: u8 = 2;
pub(super) const TAG_SYMBOL_STR: u8 = 3;
pub(super) const TAG_TIMESTAMP: u8 = 4;
/// `smallint` column data: `i16` LE × rows (sentinel = NULL).
pub(super) const TAG_SMALLINT: u8 = 5;
/// `integer` column data: `i32` LE × rows (sentinel = NULL).
pub(super) const TAG_INTEGER: u8 = 6;
/// `real` column data: `f32` LE bits × rows (NaN = NULL).
pub(super) const TAG_REAL: u8 = 7;
/// Fixed-tier numeric column data (task N3): F8 `i64` LE coeffs,
/// F16 `i128` LE coeffs (scale rides the schema typmod).
pub(super) const TAG_NUMERIC_F8: u8 = 8;
pub(super) const TAG_NUMERIC_F16: u8 = 9;
/// Variable-tier numeric column data (task N6): tag 10, then per row
/// `[blob_len u32 LE][var-blob bytes…]`; `blob_len = 0` is NULL.
pub(super) const TAG_NUMERIC_VAR: u8 = 10;
/// Schema-only type tag for `Numeric` columns in CREATE_TABLE /
/// ALTER_TABLE payloads (the tier is derived from the typmod);
/// distinct from the numeric *data* tags above.
const TAG_NUMERIC: u8 = 11;
/// UUID column data: 16 raw bytes per row in PostgreSQL network field
/// order (the all-zero value is the NULL sentinel). Tag 12 was chosen
/// as the next free value; unknown-tag readers fail closed.
pub(super) const TAG_UUID: u8 = 12;

#[inline]
pub(super) fn corrupt(msg: impl Into<String>) -> Error {
    Error::CorruptLog(msg.into())
}

#[inline]
pub(super) fn w_u8(out: &mut Vec<u8>, v: u8) {
    out.push(v);
}
#[inline]
pub(super) fn w_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

#[inline]
pub(super) fn w_layout_desc(out: &mut Vec<u8>, desc: &LayoutDesc) {
    w_u64(out, desc.epoch);
    w_u64(out, desc.body_rows);
    w_u32(out, desc.parted_crc);
    w_u32(out, desc.body_crc);
    w_u32(out, desc.codec_crc);
}

#[inline]
pub(super) fn r_layout_desc(r: &mut Reader) -> Result<LayoutDesc> {
    Ok(LayoutDesc {
        epoch: r.u64()?,
        body_rows: r.u64()?,
        parted_crc: r.u32()?,
        body_crc: r.u32()?,
        codec_crc: r.u32()?,
    })
}
#[inline]
pub(super) fn w_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}
#[inline]
pub(super) fn w_i16(out: &mut Vec<u8>, v: i16) {
    out.extend_from_slice(&v.to_le_bytes());
}
#[inline]
pub(super) fn w_i32(out: &mut Vec<u8>, v: i32) {
    out.extend_from_slice(&v.to_le_bytes());
}
#[inline]
pub(super) fn w_i64(out: &mut Vec<u8>, v: i64) {
    out.extend_from_slice(&v.to_le_bytes());
}
#[inline]
pub(super) fn w_i128(out: &mut Vec<u8>, v: i128) {
    out.extend_from_slice(&v.to_le_bytes());
}
#[inline]
pub(super) fn w_str(out: &mut Vec<u8>, s: &str) {
    w_u32(out, s.len() as u32);
    out.extend_from_slice(s.as_bytes());
}

#[derive(Clone)]
pub(super) struct Reader<'a> {
    pub(super) buf: &'a [u8],
    pub(super) pos: usize,
}
impl<'a> Reader<'a> {
    pub(super) fn new(buf: &'a [u8]) -> Self {
        Reader { buf, pos: 0 }
    }
    pub(super) fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }
    pub(super) fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.remaining() < n {
            return Err(corrupt(format!(
                "payload truncated: need {n} bytes, have {}",
                self.remaining()
            )));
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }
    pub(super) fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub(super) fn u32(&mut self) -> Result<u32> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    pub(super) fn u64(&mut self) -> Result<u64> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
    pub(super) fn i16(&mut self) -> Result<i16> {
        let b = self.take(2)?;
        Ok(i16::from_le_bytes([b[0], b[1]]))
    }
    pub(super) fn i32(&mut self) -> Result<i32> {
        Ok(self.u32()? as i32)
    }
    pub(super) fn i64(&mut self) -> Result<i64> {
        Ok(self.u64()? as i64)
    }
    pub(super) fn i128(&mut self) -> Result<i128> {
        let b = self.take(16)?;
        Ok(i128::from_le_bytes(b.try_into().expect("16-byte take")))
    }
    pub(super) fn string(&mut self) -> Result<String> {
        let len = self.u32()? as usize;
        let bytes = self.take(len)?;
        String::from_utf8(bytes.to_vec()).map_err(|e| corrupt(format!("invalid utf8 string: {e}")))
    }
    pub(super) fn finish(&self) -> Result<()> {
        if self.pos != self.buf.len() {
            return Err(corrupt(format!(
                "payload has {} trailing bytes",
                self.buf.len() - self.pos
            )));
        }
        Ok(())
    }
}

pub(super) fn parse_date(r: &mut Reader, what: &str) -> Result<Date> {
    let date_s = r.string()?;
    Date::parse(&date_s).map_err(|_| corrupt(format!("bad date in {what}: {date_s:?}")))
}

// ---------------------------------------------------------------------------
// Schema v2 payload codec (design §5.1) with the v2.1 typmod rung
// (NUMERIC-TYPES §4.3)
// ---------------------------------------------------------------------------
//
// Per column (v2.1, the only layout current encoders write):
// `[name][type u8][typmod i32][id u32][default-tag u8][typed value…]`.
// The v2 layout is the same without the `[typmod i32]` field; decode
// tries v2 first, then v2.1, each requiring exact consumption of the
// enclosing payload (the §5.1 ladder), so logs written before the
// typmod rung still replay.
// Default tags (the design fixes the layout but not the byte values):
//   0 = no default
//   1 = Bool      [u8 0/1]
//   2 = Long      [i64 LE]
//   3 = Float     [u64 LE bits]
//   4 = Symbol    [string]
//   5 = Timestamp [i64 LE ns]
//   6 = Short     [i16 LE]
//   7 = Int       [i32 LE]
//   8 = Real      [u32 LE bits]
//   9 = Numeric   [string]
//  10 = NextVal   [u64 seq id] (integer-family columns only)
//  11 = UUID      [16 raw bytes]
// A default whose value type disagrees with the column type is
// corruption at both encode and decode.

pub(super) const DEFAULT_TAG_NONE: u8 = 0;
pub(super) const DEFAULT_TAG_BOOL: u8 = 1;
pub(super) const DEFAULT_TAG_LONG: u8 = 2;
pub(super) const DEFAULT_TAG_FLOAT: u8 = 3;
pub(super) const DEFAULT_TAG_SYMBOL: u8 = 4;
pub(super) const DEFAULT_TAG_TIMESTAMP: u8 = 5;
pub(super) const DEFAULT_TAG_SHORT: u8 = 6;
pub(super) const DEFAULT_TAG_INT: u8 = 7;
pub(super) const DEFAULT_TAG_REAL: u8 = 8;
pub(super) const DEFAULT_TAG_NUMERIC: u8 = 9;
/// Serial `nextval` default (design §10.2): `[seq_id u64]`, legal on any
/// integer-family column (Short/Int/Long).
pub(super) const DEFAULT_TAG_NEXTVAL: u8 = 10;
/// UUID default: 16 raw bytes in PostgreSQL network field order.
pub(super) const DEFAULT_TAG_UUID: u8 = 11;

/// The trailing `[flag u8][name]` CLUSTER BY encoding shared by the
/// v1/v2 CREATE layouts and the ALTER_TABLE payload.
pub(super) fn encode_cluster_flag(out: &mut Vec<u8>, cluster_by: &Option<String>) {
    match cluster_by {
        None => w_u8(out, 0),
        Some(col) => {
            w_u8(out, 1);
            w_str(out, col);
        }
    }
}

pub(super) fn check_cluster_column(schema: &[ColumnDef], col: &str) -> Result<String> {
    match schema.iter().find(|c| c.name == col) {
        Some(def) if def.ty == ColumnType::Symbol => Ok(col.to_string()),
        _ => Err(corrupt(format!(
            "CLUSTER BY column {col:?} is not a symbol column in schema"
        ))),
    }
}

pub(super) fn decode_cluster_flag(r: &mut Reader, schema: &[ColumnDef]) -> Result<Option<String>> {
    match r.u8()? {
        0 => Ok(None),
        1 => {
            let col = r.string()?;
            Ok(Some(check_cluster_column(schema, &col)?))
        }
        other => Err(corrupt(format!("bad cluster flag {other}"))),
    }
}

#[inline]
pub(super) fn type_tag(ty: ColumnType) -> u8 {
    match ty {
        ColumnType::Bool => TAG_BOOL,
        ColumnType::Short => TAG_SMALLINT,
        ColumnType::Int => TAG_INTEGER,
        ColumnType::Long => TAG_LONG,
        ColumnType::Real => TAG_REAL,
        ColumnType::Float => TAG_FLOAT,
        ColumnType::Symbol => TAG_SYMBOL_STR,
        ColumnType::Timestamp => TAG_TIMESTAMP,
        ColumnType::Numeric => TAG_NUMERIC,
        ColumnType::Uuid => TAG_UUID,
    }
}
#[inline]
pub(super) fn tag_type(tag: u8) -> Result<ColumnType> {
    Ok(match tag {
        TAG_BOOL => ColumnType::Bool,
        TAG_SMALLINT => ColumnType::Short,
        TAG_INTEGER => ColumnType::Int,
        TAG_LONG => ColumnType::Long,
        TAG_REAL => ColumnType::Real,
        TAG_FLOAT => ColumnType::Float,
        TAG_SYMBOL_STR => ColumnType::Symbol,
        TAG_TIMESTAMP => ColumnType::Timestamp,
        TAG_NUMERIC => ColumnType::Numeric,
        TAG_UUID => ColumnType::Uuid,
        other => return Err(corrupt(format!("unknown column tag {other}"))),
    })
}

/// First word of a v2 CREATE_TABLE payload. A v1 payload starts with
/// the length of the table name, which can never be this value.
pub(super) const CREATE_V2_MARKER: u32 = u32::MAX;
