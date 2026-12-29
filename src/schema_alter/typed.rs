use super::*;

// ---------------------------------------------------------------------------
// Typed chunk readers + scalar conversion (implicit matrix, §4.4)
// ---------------------------------------------------------------------------

/// One owned typed chunk read from a column file range. Fixed-tier
/// numeric columns materialise as raw coefficients at the column
/// scale; the variable tier (precision > 38 or unconstrained) has
/// no fixed width and is rejected by `require_fixed_width` before
/// any chunk is read (task N6).
pub(super) enum TypedChunk {
    Bool(Vec<u8>),
    Short(Vec<i16>),
    Int(Vec<i32>),
    Long(Vec<i64>),
    Real(Vec<f32>),
    Float(Vec<f64>),
    Symbol(Vec<u32>),
    Timestamp(Vec<i64>),
    Numeric8 {
        coeff: Vec<i64>,
        scale: i32,
    },
    Numeric16 {
        coeff: Vec<i128>,
        scale: i32,
    },
    /// Variable-tier numeric source: owned exact decimals for the
    /// range plus the `(offsets, blob)` pair backing `as_slice()`
    /// (task N7). The pair slices are relative to this chunk only,
    /// so USING expressions over a variable source decode correctly.
    NumericVar {
        values: Vec<Option<Decimal>>,
        offsets: Vec<u64>,
        blob: Vec<u8>,
    },
    /// Text-var source (declared TEXT/VARCHAR/... columns, issue
    /// #226): owned strings for the range plus the tagged
    /// `(offsets, blob)` pair backing `as_slice()`.
    TextVar {
        values: Vec<Option<String>>,
        offsets: Vec<u64>,
        blob: Vec<u8>,
    },
    /// UUID values (`UUID_NULL` marks NULL).
    Uuid(Vec<crate::uuid::Uuid>),
}

/// Fixed width of a column ALTER may materialise values for: the
/// variable numeric tier fails via `require_fixed_width` (never a
/// width of 0, so callers can never divide by it); fixed-tier
/// numeric columns materialise at their 8/16-byte widths.
pub(super) fn require_materialisable_width(def: &ColumnDef) -> Result<usize> {
    def.require_fixed_width()
}

/// Whether `def` is a 16-byte-tier numeric column (precision >= 19).
fn numeric_is_f16(def: &ColumnDef) -> bool {
    matches!(def.precision(), Some(p) if p >= 19)
}

impl TypedChunk {
    pub(super) fn len(&self) -> usize {
        match self {
            TypedChunk::Bool(v) => v.len(),
            TypedChunk::Short(v) => v.len(),
            TypedChunk::Int(v) => v.len(),
            TypedChunk::Long(v) => v.len(),
            TypedChunk::Real(v) => v.len(),
            TypedChunk::Float(v) => v.len(),
            TypedChunk::Symbol(v) => v.len(),
            TypedChunk::Timestamp(v) => v.len(),
            TypedChunk::Numeric8 { coeff, .. } => coeff.len(),
            TypedChunk::Numeric16 { coeff, .. } => coeff.len(),
            TypedChunk::NumericVar { values, .. } => values.len(),
            TypedChunk::TextVar { values, .. } => values.len(),
            TypedChunk::Uuid(v) => v.len(),
        }
    }

    pub(super) fn as_slice(&self) -> ColumnSlice<'_> {
        match self {
            TypedChunk::Bool(v) => ColumnSlice::Bool(v),
            TypedChunk::Short(v) => ColumnSlice::Short(v),
            TypedChunk::Int(v) => ColumnSlice::Int(v),
            TypedChunk::Long(v) => ColumnSlice::Long(v),
            TypedChunk::Real(v) => ColumnSlice::Real(v),
            TypedChunk::Float(v) => ColumnSlice::Float(v),
            TypedChunk::Symbol(v) => ColumnSlice::Symbol(v),
            TypedChunk::Timestamp(v) => ColumnSlice::Timestamp(v),
            TypedChunk::Numeric8 { coeff, scale } => ColumnSlice::Numeric8 {
                coeff,
                scale: *scale,
            },
            TypedChunk::Numeric16 { coeff, scale } => ColumnSlice::Numeric16 {
                coeff,
                scale: *scale,
            },
            TypedChunk::NumericVar { offsets, blob, .. } => {
                ColumnSlice::NumericVar { offsets, blob }
            }
            TypedChunk::TextVar { offsets, blob, .. } => ColumnSlice::TextVar {
                offsets,
                blob,
                dense: None,
            },
            TypedChunk::Uuid(v) => ColumnSlice::Uuid(v),
        }
    }

    /// `n` NULL sentinels (missing-file fill).
    pub(super) fn filled(def: &ColumnDef, n: usize) -> Result<TypedChunk> {
        if def.is_text_var_column() {
            return Ok(TypedChunk::TextVar {
                values: vec![None; n],
                offsets: vec![0u64; n + 1],
                blob: Vec::new(),
            });
        }
        if def.is_variable_numeric() {
            return Ok(TypedChunk::NumericVar {
                values: vec![None; n],
                offsets: vec![0u64; n + 1],
                blob: Vec::new(),
            });
        }
        Ok(match def.ty {
            ColumnType::Bool => TypedChunk::Bool(vec![0; n]),
            ColumnType::Short => TypedChunk::Short(vec![SHORT_NULL; n]),
            ColumnType::Int => TypedChunk::Int(vec![INT_NULL; n]),
            ColumnType::Long => TypedChunk::Long(vec![LONG_NULL; n]),
            ColumnType::Real => TypedChunk::Real(vec![REAL_NULL; n]),
            ColumnType::Float => TypedChunk::Float(vec![FLOAT_NULL; n]),
            ColumnType::Symbol => TypedChunk::Symbol(vec![SYMBOL_NULL; n]),
            ColumnType::Timestamp => TypedChunk::Timestamp(vec![TIMESTAMP_NULL; n]),
            ColumnType::Numeric => {
                let scale = i32::from(def.scale());
                if numeric_is_f16(def) {
                    TypedChunk::Numeric16 {
                        coeff: vec![NUMERIC16_NULL; n],
                        scale,
                    }
                } else {
                    TypedChunk::Numeric8 {
                        coeff: vec![NUMERIC8_NULL; n],
                        scale,
                    }
                }
            }
            ColumnType::Uuid => TypedChunk::Uuid(vec![crate::types::UUID_NULL; n]),
        })
    }
}

/// Read `[start, start+count)` rows of a column file as a typed
/// chunk. A short/missing tail pads with NULL sentinels (torn or
/// partially-written column files must never panic a build), a
/// missing file reads as all-NULL.
pub(super) fn read_typed_range(
    path: &Path,
    def: &ColumnDef,
    start: usize,
    count: usize,
) -> Result<TypedChunk> {
    // Variable-tier numeric is an (offsets, blob) file pair (task N7):
    // decode the requested row range into owned decimals so it can be
    // a retype source (or a USING input) like any other column.
    if def.is_text_var_column() {
        return read_text_var_range(path, start, count);
    }
    if def.is_variable_numeric() {
        return read_var_range(path, start, count);
    }
    // Fixed-tier numeric reads its 8/16-byte coefficients; a stray
    // variable tier never reaches the width-0 division below.
    let width = require_materialisable_width(def)?;
    if count == 0 {
        return TypedChunk::filled(def, 0);
    }
    let mut bytes = vec![0u8; count * width];
    let mut got = 0usize;
    if let Ok(mut f) = File::open(path) {
        if f.seek(SeekFrom::Start((start * width) as u64)).is_ok() {
            got = f.read(&mut bytes).unwrap_or(0);
        }
    }
    let rows = got / width;
    let mut tc = match def.ty {
        ColumnType::Bool => TypedChunk::Bool(bytes[..rows].to_vec()),
        ColumnType::Short => TypedChunk::Short(
            bytes[..rows * 2]
                .as_chunks::<2>()
                .0
                .iter()
                .map(|c| i16::from_le_bytes(*c))
                .collect(),
        ),
        ColumnType::Int => TypedChunk::Int(
            bytes[..rows * 4]
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| i32::from_le_bytes(*c))
                .collect(),
        ),
        ColumnType::Long => TypedChunk::Long(
            bytes[..rows * 8]
                .as_chunks::<8>()
                .0
                .iter()
                .map(|c| i64::from_le_bytes(*c))
                .collect(),
        ),
        ColumnType::Real => TypedChunk::Real(
            bytes[..rows * 4]
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| f32::from_bits(u32::from_le_bytes(*c)))
                .collect(),
        ),
        ColumnType::Float => TypedChunk::Float(
            bytes[..rows * 8]
                .as_chunks::<8>()
                .0
                .iter()
                .map(|c| f64::from_bits(u64::from_le_bytes(*c)))
                .collect(),
        ),
        ColumnType::Symbol => TypedChunk::Symbol(
            bytes[..rows * 4]
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| u32::from_le_bytes(*c))
                .collect(),
        ),
        ColumnType::Timestamp => TypedChunk::Timestamp(
            bytes[..rows * 8]
                .as_chunks::<8>()
                .0
                .iter()
                .map(|c| i64::from_le_bytes(*c))
                .collect(),
        ),
        ColumnType::Numeric => {
            let scale = i32::from(def.scale());
            if numeric_is_f16(def) {
                TypedChunk::Numeric16 {
                    coeff: bytes[..rows * 16]
                        .as_chunks::<16>()
                        .0
                        .iter()
                        .map(|c| i128::from_le_bytes(*c))
                        .collect(),
                    scale,
                }
            } else {
                TypedChunk::Numeric8 {
                    coeff: bytes[..rows * 8]
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .map(|c| i64::from_le_bytes(*c))
                        .collect(),
                    scale,
                }
            }
        }
        ColumnType::Uuid => TypedChunk::Uuid(
            bytes[..rows * 16]
                .as_chunks::<16>()
                .0
                .iter()
                .map(|c| crate::uuid::Uuid::from_bytes(*c))
                .collect(),
        ),
    };
    if rows < count {
        let pad = count - rows;
        match &mut tc {
            TypedChunk::Bool(v) => v.extend(std::iter::repeat_n(0, pad)),
            TypedChunk::Short(v) => v.extend(std::iter::repeat_n(SHORT_NULL, pad)),
            TypedChunk::Int(v) => v.extend(std::iter::repeat_n(INT_NULL, pad)),
            TypedChunk::Long(v) => v.extend(std::iter::repeat_n(LONG_NULL, pad)),
            TypedChunk::Real(v) => v.extend(std::iter::repeat_n(REAL_NULL, pad)),
            TypedChunk::Float(v) => v.extend(std::iter::repeat_n(FLOAT_NULL, pad)),
            TypedChunk::Symbol(v) => v.extend(std::iter::repeat_n(SYMBOL_NULL, pad)),
            TypedChunk::Timestamp(v) => v.extend(std::iter::repeat_n(TIMESTAMP_NULL, pad)),
            TypedChunk::Numeric8 { coeff, .. } => {
                coeff.extend(std::iter::repeat_n(NUMERIC8_NULL, pad))
            }
            TypedChunk::Numeric16 { coeff, .. } => {
                coeff.extend(std::iter::repeat_n(NUMERIC16_NULL, pad))
            }
            // Variable source ranges are padded inside `read_var_range`.
            TypedChunk::NumericVar { .. } | TypedChunk::TextVar { .. } => {
                unreachable!("variable range read")
            }
            TypedChunk::Uuid(v) => v.extend(std::iter::repeat_n(crate::types::UUID_NULL, pad)),
        }
    }
    Ok(tc)
}

/// Read `[start, start+count)` rows of a variable numeric (offsets,
/// blob) pair into a [`TypedChunk::NumericVar`]. Short/torn pairs pad
/// with NULLs rather than panicking (the same contract as
/// `read_typed_range`); a malformed record is a hard error so a
/// retype can never silently turn corrupt data into NULL.
fn read_var_range(path: &Path, start: usize, count: usize) -> Result<TypedChunk> {
    let blob_path = crate::types::var_blob_path(path);
    let offsets = match fs::read(path) {
        Ok(v) => v,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(Error::Io(e)),
    };
    let blob = match fs::read(&blob_path) {
        Ok(v) => v,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(Error::Io(e)),
    };
    if offsets.len() % 8 != 0 {
        return Err(Error::CorruptColumnFile(format!(
            "{}: numeric-var offsets length {} is not a multiple of 8",
            path.display(),
            offsets.len()
        )));
    }
    let at = |row: usize| -> Option<u64> {
        let lo = row.checked_mul(8)?;
        let slice = offsets.get(lo..lo + 8)?;
        Some(u64::from_le_bytes(slice.try_into().expect("8-byte offset")))
    };
    let mut values = Vec::with_capacity(count);
    let mut rel = vec![0u64; count + 1];
    let mut rel_blob = Vec::new();
    for i in 0..count {
        let row = start + i;
        match (at(row), at(row + 1)) {
            (Some(lo), Some(hi)) => {
                if hi < lo || hi as usize > blob.len() || lo as usize > blob.len() {
                    return Err(Error::CorruptColumnFile(format!(
                        "{}: numeric-var span {lo}..{hi} for row {row} exceeds blob length {}",
                        path.display(),
                        blob.len()
                    )));
                }
                let lo = lo as usize;
                let hi = hi as usize;
                if lo == hi {
                    values.push(None);
                } else {
                    values.push(Some(Decimal::from_var_blob(&blob[lo..hi])?));
                    rel_blob.extend_from_slice(&blob[lo..hi]);
                }
                rel[i + 1] = rel_blob.len() as u64;
            }
            _ => {
                // Short tail: pad with NULL, as the fixed-width path does.
                values.push(None);
                rel[i + 1] = rel_blob.len() as u64;
            }
        }
    }
    Ok(TypedChunk::NumericVar {
        values,
        offsets: rel,
        blob: rel_blob,
    })
}

/// Read `[start, start+count)` rows of a text-var (offsets, blob)
/// pair into a [`TypedChunk::TextVar`] (issue #226). Mirrors
/// `read_var_range`: short/torn pairs pad with NULLs; a malformed
/// record (bad tag / invalid UTF-8) is a hard error.
fn read_text_var_range(path: &Path, start: usize, count: usize) -> Result<TypedChunk> {
    let blob_path = crate::types::var_blob_path(path);
    let offsets = match fs::read(path) {
        Ok(v) => v,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(Error::Io(e)),
    };
    let blob = match fs::read(&blob_path) {
        Ok(v) => v,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(Error::Io(e)),
    };
    if offsets.len() % 8 != 0 {
        return Err(Error::CorruptColumnFile(format!(
            "{}: text-var offsets length {} is not a multiple of 8",
            path.display(),
            offsets.len()
        )));
    }
    // Parsed offsets for exact-literal reference checks (#280):
    // a reference in range must name exactly one whole literal
    // record of the source pair, never an interior 0x01 byte.
    let parsed_offsets: Vec<u64> = offsets
        .as_chunks::<8>()
        .0
        .iter()
        .map(|c| u64::from_le_bytes(*c))
        .collect();
    let at = |row: usize| -> Option<u64> {
        let lo = row.checked_mul(8)?;
        let slice = offsets.get(lo..lo + 8)?;
        Some(u64::from_le_bytes(slice.try_into().expect("8-byte offset")))
    };
    let mut values = Vec::with_capacity(count);
    let mut rel = vec![0u64; count + 1];
    let mut rel_blob = Vec::new();
    for i in 0..count {
        let row = start + i;
        match (at(row), at(row + 1)) {
            (Some(lo), Some(hi)) => {
                if hi < lo || hi as usize > blob.len() || lo as usize > blob.len() {
                    return Err(Error::CorruptColumnFile(format!(
                        "{}: text-var span {lo}..{hi} for row {row} exceeds blob length {}",
                        path.display(),
                        blob.len()
                    )));
                }
                let lo = lo as usize;
                let hi = hi as usize;
                values.push(crate::types::text_var_decode_at(&blob[lo..hi], &blob)?);
                if lo != hi {
                    // Expand a dictionary reference (round 2, #226) to
                    // its literal target span: the rebased blob has
                    // different absolute offsets than the source blob.
                    match crate::types::text_var_ref_parts(&blob[lo..hi]) {
                        Some((target, len)) => {
                            if !crate::types::text_var_ref_exact_literal_at(
                                &parsed_offsets,
                                &blob,
                                target,
                                len,
                            ) {
                                return Err(Error::CorruptColumnFile(format!(
                                    "{}: text-var reference for row {row} does not \
                                     point at an exact literal record",
                                    path.display()
                                )));
                            }
                            let t = target as usize;
                            let lit = blob.get(t..t + 1 + len as usize).ok_or_else(|| {
                                Error::CorruptColumnFile(format!(
                                    "{}: text-var reference for row {row} out of blob",
                                    path.display()
                                ))
                            })?;
                            rel_blob.extend_from_slice(lit);
                        }
                        None => rel_blob.extend_from_slice(&blob[lo..hi]),
                    }
                }
                rel[i + 1] = rel_blob.len() as u64;
            }
            _ => {
                values.push(None);
                rel[i + 1] = rel_blob.len() as u64;
            }
        }
    }
    Ok(TypedChunk::TextVar {
        values,
        offsets: rel,
        blob: rel_blob,
    })
}

/// Append text-var records for `values` to the pair at `path`
/// starting at row `start` (issue #226; mirror of `append_var_pair`).
pub(super) fn append_text_var_pair(
    path: &Path,
    start: usize,
    values: &[Option<String>],
) -> Result<()> {
    let blob_path = crate::types::var_blob_path(path);
    let offsets = fs::read(path)?;
    let at = start
        .checked_mul(8)
        .and_then(|lo| offsets.get(lo..lo + 8))
        .ok_or_else(|| {
            Error::CorruptColumnFile(format!(
                "{}: text-var offsets has no entry for row {start}",
                path.display()
            ))
        })?;
    let mut len = u64::from_le_bytes(at.try_into().expect("8-byte offset"));
    let mut blob = OpenOptions::new().append(true).open(&blob_path)?;
    let mut off = OpenOptions::new().append(true).open(path)?;
    let mut record: Vec<u8> = Vec::new();
    for value in values {
        if value.is_some() {
            record.clear();
            crate::types::text_var_encode(value.as_deref(), &mut record);
            blob.write_all(&record)?;
            len += record.len() as u64;
        }
        off.write_all(&len.to_le_bytes())?;
    }
    blob.sync_all()?;
    off.sync_all()?;
    Ok(())
}

/// Write a text-var pair of `rows` rows all holding `value`
/// (`None` = all NULL) at `path` (issue #226).
pub(super) fn write_filled_text_var_pair(
    path: &Path,
    rows: usize,
    value: Option<&str>,
) -> Result<()> {
    let blob_path = crate::types::var_blob_path(path);
    let mut offsets: Vec<u8> = Vec::with_capacity((rows + 1) * 8);
    let mut blob_bytes: Vec<u8> = Vec::new();
    offsets.extend_from_slice(&0u64.to_le_bytes());
    for _ in 0..rows {
        crate::types::text_var_encode(value, &mut blob_bytes);
        offsets.extend_from_slice(&(blob_bytes.len() as u64).to_le_bytes());
    }
    let mut f = File::create(path)?;
    f.write_all(&offsets)?;
    f.sync_all()?;
    let mut bf = File::create(&blob_path)?;
    bf.write_all(&blob_bytes)?;
    bf.sync_all()?;
    Ok(())
}

/// Apply a variable-tier numeric target's typmod: constrained
/// columns round half away from zero and range-check (PG rules),
/// unconstrained columns keep the exact value (including specials).
pub(super) fn decimal_for_var_target(def: &ColumnDef, d: Decimal) -> Result<Decimal> {
    if let Some(p) = def.precision() {
        if d.is_special() {
            return Err(Error::Overflow("numeric field overflow".into()));
        }
        d.apply_precision_scale(Some(p), def.scale())
    } else {
        Ok(d)
    }
}

/// Write a fresh variable numeric pair (`path` offsets, `path~var`
/// blob) holding exactly `values`. NULL rows produce zero-length
/// spans (design §5.4).
pub(super) fn write_var_pair(path: &Path, values: &[Option<Decimal>]) -> Result<()> {
    let blob_path = crate::types::var_blob_path(path);
    let mut off = File::create(path)?;
    let mut blob = File::create(&blob_path)?;
    let mut len = 0u64;
    off.write_all(&len.to_le_bytes())?;
    for value in values {
        if let Some(d) = value {
            let record = d.to_var_blob();
            blob.write_all(&record)?;
            len += record.len() as u64;
        }
        off.write_all(&len.to_le_bytes())?;
    }
    blob.sync_all()?;
    off.sync_all()?;
    Ok(())
}

/// Append `values` to an existing variable numeric pair. `start` is
/// the number of rows already encoded (offsets has `start + 1`
/// entries); the blob prefix length is read from that last offset.
pub(super) fn append_var_pair(path: &Path, start: usize, values: &[Option<Decimal>]) -> Result<()> {
    let blob_path = crate::types::var_blob_path(path);
    let offsets = fs::read(path)?;
    let at = start
        .checked_mul(8)
        .and_then(|lo| offsets.get(lo..lo + 8))
        .ok_or_else(|| {
            Error::CorruptColumnFile(format!(
                "{}: numeric-var offsets has no entry for row {start}",
                path.display()
            ))
        })?;
    let mut len = u64::from_le_bytes(at.try_into().expect("8-byte offset"));
    let mut blob = OpenOptions::new().append(true).open(&blob_path)?;
    let mut off = OpenOptions::new().append(true).open(path)?;
    for value in values {
        if let Some(d) = value {
            let record = d.to_var_blob();
            blob.write_all(&record)?;
            len += record.len() as u64;
        }
        off.write_all(&len.to_le_bytes())?;
    }
    blob.sync_all()?;
    off.sync_all()?;
    Ok(())
}

/// One scalar value lifted out of a typed chunk / mem column.
/// Storage sentinels in these payloads mean SQL NULL (they were
/// read back from a column file / mem vector), never genuine
/// minimum values: conversions below pass them through as the
/// target type's NULL sentinel, while a genuine value equal to the
/// target's minimum (e.g. `-32768` read from a `Long` column and
/// converted to `Short`) is a `22003` overflow via `checked_*`.
pub(super) enum Scalar {
    Bool(u8),
    Short(i16),
    Int(i32),
    Long(i64),
    Real(f32),
    Float(f64),
    /// Payload kept for diagnostics (`scalar_kind`); implicit
    /// conversions never consume symbol values.
    #[allow(dead_code)]
    Symbol(u32),
    /// Text-var string value (issue #226; `None` = SQL NULL).
    /// Implicit conversions treat it like a symbol value (USING
    /// required), exactly as dictionary-stored text did.
    #[allow(dead_code)]
    Text(Option<String>),
    Timestamp(i64),
    /// Exact-decimal value (`None` = NULL sentinel coefficient).
    Numeric(Option<Decimal>),
    /// UUID value (the all-zero UUID is the NULL sentinel).
    Uuid(crate::uuid::Uuid),
}

pub(super) fn scalar_at(tc: &TypedChunk, i: usize) -> Scalar {
    match tc {
        TypedChunk::Bool(v) => Scalar::Bool(v.get(i).copied().unwrap_or(crate::types::BOOL_NULL)),
        TypedChunk::Short(v) => Scalar::Short(v.get(i).copied().unwrap_or(SHORT_NULL)),
        TypedChunk::Int(v) => Scalar::Int(v.get(i).copied().unwrap_or(INT_NULL)),
        TypedChunk::Long(v) => Scalar::Long(v.get(i).copied().unwrap_or(LONG_NULL)),
        TypedChunk::Real(v) => Scalar::Real(v.get(i).copied().unwrap_or(REAL_NULL)),
        TypedChunk::Float(v) => Scalar::Float(v.get(i).copied().unwrap_or(FLOAT_NULL)),
        TypedChunk::Symbol(v) => Scalar::Symbol(v.get(i).copied().unwrap_or(SYMBOL_NULL)),
        TypedChunk::Timestamp(v) => Scalar::Timestamp(v.get(i).copied().unwrap_or(TIMESTAMP_NULL)),
        TypedChunk::Numeric8 { coeff, scale } => Scalar::Numeric(
            coeff
                .get(i)
                .and_then(|&x| (x != NUMERIC8_NULL).then(|| Decimal::from_coeff8(x, *scale))),
        ),
        TypedChunk::Numeric16 { coeff, scale } => Scalar::Numeric(
            coeff
                .get(i)
                .and_then(|&x| (x != NUMERIC16_NULL).then(|| Decimal::from_coeff16(x, *scale))),
        ),
        TypedChunk::NumericVar { values, .. } => Scalar::Numeric(values.get(i).cloned().flatten()),
        TypedChunk::TextVar { values, .. } => {
            Scalar::Text(values.get(i).cloned().unwrap_or_default())
        }
        TypedChunk::Uuid(v) => Scalar::Uuid(v.get(i).copied().unwrap_or(crate::types::UUID_NULL)),
    }
}

pub(super) fn scalar_at_mem(mc: &MemColumn, i: usize) -> Scalar {
    match mc {
        MemColumn::Bool(v) => Scalar::Bool(v.get(i).copied().unwrap_or(crate::types::BOOL_NULL)),
        MemColumn::Short(v) => Scalar::Short(v.get(i).copied().unwrap_or(SHORT_NULL)),
        MemColumn::Int(v) => Scalar::Int(v.get(i).copied().unwrap_or(INT_NULL)),
        MemColumn::Long(v) => Scalar::Long(v.get(i).copied().unwrap_or(LONG_NULL)),
        MemColumn::Real(v) => Scalar::Real(v.get(i).copied().unwrap_or(REAL_NULL)),
        MemColumn::Float(v) => Scalar::Float(v.get(i).copied().unwrap_or(FLOAT_NULL)),
        MemColumn::Symbol(v) => Scalar::Symbol(v.get(i).copied().unwrap_or(SYMBOL_NULL)),
        MemColumn::Timestamp(v) => Scalar::Timestamp(v.get(i).copied().unwrap_or(TIMESTAMP_NULL)),
        MemColumn::Numeric8 { coeff, scale } => Scalar::Numeric(
            coeff
                .get(i)
                .and_then(|&x| (x != NUMERIC8_NULL).then(|| Decimal::from_coeff8(x, *scale))),
        ),
        MemColumn::Numeric16 { coeff, scale } => Scalar::Numeric(
            coeff
                .get(i)
                .and_then(|&x| (x != NUMERIC16_NULL).then(|| Decimal::from_coeff16(x, *scale))),
        ),
        MemColumn::NumericVar { values, .. } => Scalar::Numeric(values.get(i).cloned().flatten()),
        MemColumn::Uuid(v) => Scalar::Uuid(v.get(i).copied().unwrap_or(crate::types::UUID_NULL)),
    }
}

pub(super) fn type_err(msg: String) -> Error {
    Error::TypeError(msg)
}

/// Float/real → smallint implicit conversion: rounds half to even
/// (as `CAST` does), NaN→NULL sentinel, and a
/// range check on the rounded value — the type minimum itself
/// (`-32768.0`, the NULL sentinel) and anything beyond the maximum
/// is `22003`, never a silent NULL or wrap.
fn round_checked_short(f: f64) -> Result<i16> {
    if f.is_nan() {
        return Ok(SHORT_NULL);
    }
    // Round half to even, as `CAST`, PostgreSQL and kdb+ do.
    let t = f.round_ties_even();
    if t <= -32_768.0 || t >= 32_768.0 {
        return Err(Error::Overflow("smallint out of range".to_string()));
    }
    Ok(t as i16)
}

/// [`round_checked_short`] for `Int` targets.
fn round_checked_int(f: f64) -> Result<i32> {
    if f.is_nan() {
        return Ok(INT_NULL);
    }
    // Round half to even, as `CAST`, PostgreSQL and kdb+ do.
    let t = f.round_ties_even();
    if t <= -2_147_483_648.0 || t >= 2_147_483_648.0 {
        return Err(Error::Overflow("integer out of range".to_string()));
    }
    Ok(t as i32)
}

/// [`round_checked_short`] for `Long` targets: the truncated value
/// must not be the `LONG_NULL` sentinel nor beyond `i64::MAX`
/// (no saturating cast — overflow is `22003`).
fn round_checked_long(f: f64) -> Result<i64> {
    if f.is_nan() {
        return Ok(LONG_NULL);
    }
    // Round half to even, as `CAST`, PostgreSQL and kdb+ do.
    let t = f.round_ties_even();
    if t <= -9_223_372_036_854_775_808.0 || t >= 9_223_372_036_854_775_808.0 {
        return Err(Error::Overflow("bigint out of range".to_string()));
    }
    Ok(t as i64)
}

/// Exact-decimal view of one scalar for a NUMERIC target
/// (`None` = SQL NULL): NULL sentinels stay NULL, integers widen
/// exactly, real/double go through the shortest round-trip decimal
/// text (PG float->numeric, decision D12), bool/symbol/timestamp
/// sources require USING (the §4.4 implicit matrix).
pub(super) fn scalar_to_decimal_opt(s: &Scalar) -> Result<Option<Decimal>> {
    Ok(match s {
        Scalar::Bool(_)
        | Scalar::Symbol(_)
        | Scalar::Text(_)
        | Scalar::Timestamp(_)
        | Scalar::Uuid(_) => {
            return Err(type_err(format!(
                "implicit conversion to NUMERIC from {} requires USING",
                scalar_kind(s)
            )))
        }
        Scalar::Short(n) => (*n != SHORT_NULL).then(|| Decimal::from_i64(i64::from(*n))),
        Scalar::Int(n) => (*n != INT_NULL).then(|| Decimal::from_i64(i64::from(*n))),
        Scalar::Long(n) => (*n != LONG_NULL).then(|| Decimal::from_i64(*n)),
        Scalar::Real(f) => (!f.is_nan()).then(|| Decimal::from_f64(f64::from(*f))),
        Scalar::Float(f) => (!f.is_nan()).then(|| Decimal::from_f64(*f)),
        Scalar::Numeric(d) => d.clone(),
    })
}

/// Implicit-matrix conversion of one scalar to bool (§4.4):
/// NULL→false (ALTER's implicit matrix), integer→bool 0=false else true,
/// float/real→bool likewise (NaN→false).
fn scalar_to_bool(s: &Scalar) -> Result<u8> {
    Ok(match s {
        Scalar::Bool(b) => u8::from(crate::types::bool_from_stored(*b).unwrap_or(false)),
        Scalar::Short(n) => u8::from(*n != SHORT_NULL && *n != 0),
        Scalar::Int(n) => u8::from(*n != INT_NULL && *n != 0),
        Scalar::Long(n) => u8::from(*n != LONG_NULL && *n != 0),
        Scalar::Real(f) => u8::from(!f.is_nan() && *f != 0.0),
        Scalar::Float(f) => u8::from(!f.is_nan() && *f != 0.0),
        Scalar::Symbol(_)
        | Scalar::Text(_)
        | Scalar::Timestamp(_)
        | Scalar::Numeric(_)
        | Scalar::Uuid(_) => {
            return Err(type_err(format!(
                "implicit conversion to BOOLEAN from {} requires USING",
                scalar_kind(s)
            )))
        }
    })
}

/// To smallint: NULL stays NULL; genuine values are range-checked
/// (`checked_short` rejects the minimum and out-of-range `22003`).
fn scalar_to_short(s: &Scalar) -> Result<i16> {
    Ok(match s {
        Scalar::Bool(b) => checked_short(i64::from(*b))?,
        Scalar::Short(n) => *n,
        Scalar::Int(n) => {
            if *n == INT_NULL {
                SHORT_NULL
            } else {
                checked_short(i64::from(*n))?
            }
        }
        Scalar::Long(n) => {
            if *n == LONG_NULL {
                SHORT_NULL
            } else {
                checked_short(*n)?
            }
        }
        Scalar::Real(f) => round_checked_short(f64::from(*f))?,
        Scalar::Float(f) => round_checked_short(*f)?,
        Scalar::Numeric(None) => SHORT_NULL,
        Scalar::Numeric(Some(d)) => checked_short(decimal_to_i64_round(d)?)?,
        Scalar::Symbol(_) | Scalar::Text(_) | Scalar::Timestamp(_) | Scalar::Uuid(_) => {
            return Err(type_err(format!(
                "implicit conversion to SMALLINT from {} requires USING",
                scalar_kind(s)
            )))
        }
    })
}

/// To integer: [`scalar_to_short`] at 4-byte width.
fn scalar_to_int(s: &Scalar) -> Result<i32> {
    Ok(match s {
        Scalar::Bool(b) => checked_int(i64::from(*b))?,
        Scalar::Short(n) => {
            if *n == SHORT_NULL {
                INT_NULL
            } else {
                checked_int(i64::from(*n))?
            }
        }
        Scalar::Int(n) => *n,
        Scalar::Long(n) => {
            if *n == LONG_NULL {
                INT_NULL
            } else {
                checked_int(*n)?
            }
        }
        Scalar::Real(f) => round_checked_int(f64::from(*f))?,
        Scalar::Float(f) => round_checked_int(*f)?,
        Scalar::Numeric(None) => INT_NULL,
        Scalar::Numeric(Some(d)) => checked_int(decimal_to_i64_round(d)?)?,
        Scalar::Symbol(_) | Scalar::Text(_) | Scalar::Timestamp(_) | Scalar::Uuid(_) => {
            return Err(type_err(format!(
                "implicit conversion to INTEGER from {} requires USING",
                scalar_kind(s)
            )))
        }
    })
}

/// To long: float/real round half to even with a range check
/// (NaN→NULL; the minimum and overflow are `22003`, never a silent
/// NULL from a saturating cast), bool 0/1, integer widening,
/// timestamp/long identity bits.
fn scalar_to_long(s: &Scalar) -> Result<i64> {
    Ok(match s {
        Scalar::Bool(b) => i64::from(*b),
        Scalar::Short(n) => {
            if *n == SHORT_NULL {
                LONG_NULL
            } else {
                i64::from(*n)
            }
        }
        Scalar::Int(n) => {
            if *n == INT_NULL {
                LONG_NULL
            } else {
                i64::from(*n)
            }
        }
        Scalar::Long(n) => *n,
        Scalar::Real(f) => round_checked_long(f64::from(*f))?,
        Scalar::Float(f) => round_checked_long(*f)?,
        Scalar::Numeric(None) => LONG_NULL,
        Scalar::Numeric(Some(d)) => checked_long(decimal_to_i64_round(d)?)?,
        Scalar::Timestamp(n) => *n,
        Scalar::Symbol(_) | Scalar::Text(_) | Scalar::Uuid(_) => {
            return Err(type_err(format!(
                "implicit conversion to LONG from {} requires USING",
                scalar_kind(s)
            )))
        }
    })
}

/// To real: integer→float `as f32` (NULL→NaN null), float→real
/// `as f32` mirroring `push_typed` (NaN→NULL), bool 0.0/1.0.
fn scalar_to_real(s: &Scalar) -> Result<f32> {
    Ok(match s {
        Scalar::Bool(b) => f32::from(*b),
        Scalar::Short(n) => {
            if *n == SHORT_NULL {
                REAL_NULL
            } else {
                *n as f32
            }
        }
        Scalar::Int(n) => {
            if *n == INT_NULL {
                REAL_NULL
            } else {
                *n as f32
            }
        }
        Scalar::Long(n) => {
            if *n == LONG_NULL {
                REAL_NULL
            } else {
                *n as f32
            }
        }
        Scalar::Real(f) => *f,
        Scalar::Float(f) => {
            if f.is_nan() {
                REAL_NULL
            } else {
                *f as f32
            }
        }
        Scalar::Numeric(None) => REAL_NULL,
        Scalar::Numeric(Some(d)) => {
            let f = d.to_f64() as f32;
            if f.is_nan() {
                REAL_NULL
            } else {
                f
            }
        }
        Scalar::Symbol(_) | Scalar::Text(_) | Scalar::Timestamp(_) | Scalar::Uuid(_) => {
            return Err(type_err(format!(
                "implicit conversion to REAL from {} requires USING",
                scalar_kind(s)
            )))
        }
    })
}

/// To float: integer→float `as f64` (NULL→NaN null), real widening
/// to f64, bool 0.0/1.0.
fn scalar_to_float(s: &Scalar) -> Result<f64> {
    Ok(match s {
        Scalar::Bool(b) => f64::from(*b),
        Scalar::Short(n) => {
            if *n == SHORT_NULL {
                FLOAT_NULL
            } else {
                f64::from(*n)
            }
        }
        Scalar::Int(n) => {
            if *n == INT_NULL {
                FLOAT_NULL
            } else {
                f64::from(*n)
            }
        }
        Scalar::Long(n) => {
            if *n == LONG_NULL {
                FLOAT_NULL
            } else {
                *n as f64
            }
        }
        Scalar::Real(f) => {
            if f.is_nan() {
                FLOAT_NULL
            } else {
                f64::from(*f)
            }
        }
        Scalar::Float(f) => *f,
        Scalar::Numeric(None) => FLOAT_NULL,
        Scalar::Numeric(Some(d)) => d.to_f64(),
        Scalar::Symbol(_) | Scalar::Text(_) | Scalar::Timestamp(_) | Scalar::Uuid(_) => {
            return Err(type_err(format!(
                "implicit conversion to DOUBLE from {} requires USING",
                scalar_kind(s)
            )))
        }
    })
}

/// To timestamp: long↔timestamp identity bits only.
fn scalar_to_timestamp(s: &Scalar) -> Result<i64> {
    Ok(match s {
        Scalar::Long(n) => *n,
        Scalar::Timestamp(n) => *n,
        Scalar::Bool(_)
        | Scalar::Short(_)
        | Scalar::Int(_)
        | Scalar::Real(_)
        | Scalar::Float(_)
        | Scalar::Numeric(_)
        | Scalar::Symbol(_)
        | Scalar::Text(_)
        | Scalar::Uuid(_) => {
            return Err(type_err(format!(
                "implicit conversion to TIMESTAMP from {} requires USING",
                scalar_kind(s)
            )))
        }
    })
}

/// To UUID: only a UUID source converts implicitly; every other
/// scalar requires an explicit `USING` expression (v1 restriction).
fn scalar_to_uuid(s: &Scalar) -> Result<crate::uuid::Uuid> {
    match s {
        Scalar::Uuid(u) => Ok(*u),
        other => Err(type_err(format!(
            "implicit conversion to UUID from {} requires USING",
            scalar_kind(other)
        ))),
    }
}

fn scalar_kind(s: &Scalar) -> &'static str {
    match s {
        Scalar::Bool(_) => "BOOLEAN",
        Scalar::Short(_) => "SMALLINT",
        Scalar::Int(_) => "INTEGER",
        Scalar::Long(_) => "LONG",
        Scalar::Real(_) => "REAL",
        Scalar::Float(_) => "DOUBLE",
        Scalar::Symbol(_) => "SYMBOL",
        Scalar::Text(_) => "TEXT",
        Scalar::Timestamp(_) => "TIMESTAMP",
        Scalar::Numeric(_) => "NUMERIC",
        Scalar::Uuid(_) => "UUID",
    }
}

/// Append one implicit-converted scalar's file bytes.
pub(super) fn emit_scalar(def: &ColumnDef, s: &Scalar, out: &mut Vec<u8>) -> Result<()> {
    match def.ty {
        ColumnType::Bool => out.push(scalar_to_bool(s)?),
        ColumnType::Short => out.extend_from_slice(&scalar_to_short(s)?.to_le_bytes()),
        ColumnType::Int => out.extend_from_slice(&scalar_to_int(s)?.to_le_bytes()),
        ColumnType::Long => out.extend_from_slice(&scalar_to_long(s)?.to_le_bytes()),
        ColumnType::Real => out.extend_from_slice(&scalar_to_real(s)?.to_bits().to_le_bytes()),
        ColumnType::Float => out.extend_from_slice(&scalar_to_float(s)?.to_bits().to_le_bytes()),
        ColumnType::Timestamp => out.extend_from_slice(&scalar_to_timestamp(s)?.to_le_bytes()),
        ColumnType::Symbol => {
            return Err(type_err(
                "implicit conversion to SYMBOL requires USING".to_string(),
            ))
        }
        ColumnType::Numeric => match scalar_to_decimal_opt(s)? {
            None => out.extend_from_slice(&null_bytes(def)?),
            Some(d) => match d.to_fixed_coeff(def.typmod)? {
                FixedCoeff::F8(c) => out.extend_from_slice(&c.to_le_bytes()),
                FixedCoeff::F16(c) => out.extend_from_slice(&c.to_le_bytes()),
            },
        },
        ColumnType::Uuid => out.extend_from_slice(scalar_to_uuid(s)?.as_bytes()),
    }
    Ok(())
}

/// Materialise converted scalars as a mem column (implicit path).
pub(super) fn mem_column_from_scalars(def: &ColumnDef, scalars: &[Scalar]) -> Result<MemColumn> {
    Ok(match def.ty {
        ColumnType::Bool => MemColumn::Bool(
            scalars
                .iter()
                .map(scalar_to_bool)
                .collect::<Result<Vec<_>>>()?,
        ),
        ColumnType::Short => MemColumn::Short(
            scalars
                .iter()
                .map(scalar_to_short)
                .collect::<Result<Vec<_>>>()?,
        ),
        ColumnType::Int => MemColumn::Int(
            scalars
                .iter()
                .map(scalar_to_int)
                .collect::<Result<Vec<_>>>()?,
        ),
        ColumnType::Long => MemColumn::Long(
            scalars
                .iter()
                .map(scalar_to_long)
                .collect::<Result<Vec<_>>>()?,
        ),
        ColumnType::Real => MemColumn::Real(
            scalars
                .iter()
                .map(scalar_to_real)
                .collect::<Result<Vec<_>>>()?,
        ),
        ColumnType::Float => MemColumn::Float(
            scalars
                .iter()
                .map(scalar_to_float)
                .collect::<Result<Vec<_>>>()?,
        ),
        ColumnType::Timestamp => MemColumn::Timestamp(
            scalars
                .iter()
                .map(scalar_to_timestamp)
                .collect::<Result<Vec<_>>>()?,
        ),
        ColumnType::Symbol => {
            return Err(type_err(
                "implicit conversion to SYMBOL requires USING".to_string(),
            ))
        }
        ColumnType::Numeric if def.is_variable_numeric() => {
            // Task N7: a rewrite INTO the variable tier keeps each
            // exact decimal (typmod rounded/checked) and owns the
            // lazily-built offset/blob pair, like an ingested column.
            let values = scalars
                .iter()
                .map(|sc| {
                    scalar_to_decimal_opt(sc)?
                        .map(|d| decimal_for_var_target(def, d))
                        .transpose()
                })
                .collect::<Result<Vec<_>>>()?;
            MemColumn::NumericVar {
                values,
                pair: std::sync::OnceLock::new(),
            }
        }
        ColumnType::Numeric => {
            let scale = i32::from(def.scale());
            if numeric_is_f16(def) {
                let mut coeff = Vec::with_capacity(scalars.len());
                for sc in scalars {
                    coeff.push(match scalar_to_decimal_opt(sc)? {
                        None => NUMERIC16_NULL,
                        Some(d) => match d.to_fixed_coeff(def.typmod)? {
                            FixedCoeff::F16(c) => c,
                            FixedCoeff::F8(c) => i128::from(c),
                        },
                    });
                }
                MemColumn::Numeric16 { coeff, scale }
            } else {
                let mut coeff = Vec::with_capacity(scalars.len());
                for sc in scalars {
                    coeff.push(match scalar_to_decimal_opt(sc)? {
                        None => NUMERIC8_NULL,
                        Some(d) => match d.to_fixed_coeff(def.typmod)? {
                            FixedCoeff::F8(c) => c,
                            FixedCoeff::F16(_) => {
                                return Err(Error::Overflow("numeric field overflow".to_string()))
                            }
                        },
                    });
                }
                MemColumn::Numeric8 { coeff, scale }
            }
        }
        ColumnType::Uuid => MemColumn::Uuid(
            scalars
                .iter()
                .map(scalar_to_uuid)
                .collect::<Result<Vec<_>>>()?,
        ),
    })
}

/// NULL-sentinel bytes of one value of `def`'s type.
pub(super) fn null_bytes(def: &ColumnDef) -> Result<Vec<u8>> {
    Ok(match def.ty {
        ColumnType::Bool => vec![crate::types::BOOL_NULL],
        ColumnType::Short => SHORT_NULL.to_le_bytes().to_vec(),
        ColumnType::Int => INT_NULL.to_le_bytes().to_vec(),
        ColumnType::Long => LONG_NULL.to_le_bytes().to_vec(),
        ColumnType::Real => REAL_NULL.to_bits().to_le_bytes().to_vec(),
        ColumnType::Float => FLOAT_NULL.to_bits().to_le_bytes().to_vec(),
        ColumnType::Symbol => SYMBOL_NULL.to_le_bytes().to_vec(),
        ColumnType::Timestamp => TIMESTAMP_NULL.to_le_bytes().to_vec(),
        ColumnType::Numeric => {
            if numeric_is_f16(def) {
                NUMERIC16_NULL.to_le_bytes().to_vec()
            } else {
                NUMERIC8_NULL.to_le_bytes().to_vec()
            }
        }
        ColumnType::Uuid => vec![0u8; 16],
    })
}

/// Materialise an all-NULL variable numeric pair of `rows` values:
/// `rows + 1` zero offsets (every span is zero-length = NULL) plus an
/// empty blob. Used when an ALTER needs a fresh variable column and
/// when a missing source pair falls back to NULLs.
pub(super) fn write_empty_var_pair(path: &Path, rows: usize) -> Result<()> {
    let mut f = File::create(path)?;
    let offsets = vec![0u8; (rows.saturating_add(1)).saturating_mul(8)];
    f.write_all(&offsets)?;
    f.sync_all()?;
    let blob = crate::types::var_blob_path(path);
    File::create(&blob)?.sync_all()?;
    Ok(())
}

/// File bytes of one default value (interning symbol defaults).
/// A default whose type does not match the column, or that equals
/// the type's NULL sentinel (a genuine minimum value, `22003`
/// never a silent NULL — design §5.1), is an error; `validate_schema`
/// already rejects these on the planner path, and this keeps
/// hand-built WAL schemas honest too. NaN real/float defaults keep
/// their accepted fills-as-NULL behaviour (see `validate_schema`).
pub(super) fn default_row_bytes(
    def: &ColumnDef,
    default: &Option<ColumnDefault>,
    interner: &Interner,
) -> Result<Vec<u8>> {
    let Some(d) = default else {
        return null_bytes(def);
    };
    require_materialisable_width(def)?;
    if d.ty() != def.ty {
        return Err(type_err(format!(
            "default for column {:?} has type {}, expected {}",
            def.name,
            d.ty().as_str(),
            def.ty.as_str()
        )));
    }
    match d {
        ColumnDefault::Short(n) if *n == SHORT_NULL => {
            return Err(Error::Overflow("smallint out of range".to_string()));
        }
        ColumnDefault::Short(_) => {}
        ColumnDefault::Int(n) if *n == INT_NULL => {
            return Err(Error::Overflow("integer out of range".to_string()));
        }
        ColumnDefault::Int(_) => {}
        ColumnDefault::Long(n) if *n == LONG_NULL => {
            return Err(Error::Overflow("bigint out of range".to_string()));
        }
        ColumnDefault::Long(_) => {}
        ColumnDefault::Uuid(u) if u.is_null() => {
            return Err(Error::Overflow(
                "uuid all-zero value is reserved for NULL".to_string(),
            ));
        }
        ColumnDefault::Bool(_)
        | ColumnDefault::Real(_)
        | ColumnDefault::Float(_)
        | ColumnDefault::Symbol(_)
        | ColumnDefault::Numeric(_)
        | ColumnDefault::Timestamp(_)
        | ColumnDefault::Uuid(_) => {}
        ColumnDefault::NextVal(_) => {
            // Serial ADD COLUMN / generation fill is rejected in v1
            // (design §10.7); a serial default is never materialised here.
            return Err(Error::Unsupported(
                "ADD COLUMN with a serial default is not supported".to_string(),
            ));
        }
    }
    Ok(match d {
        ColumnDefault::Bool(b) => vec![u8::from(*b)],
        ColumnDefault::Short(n) => n.to_le_bytes().to_vec(),
        ColumnDefault::Int(n) => n.to_le_bytes().to_vec(),
        ColumnDefault::Long(n) => n.to_le_bytes().to_vec(),
        ColumnDefault::Real(f) => f.to_bits().to_le_bytes().to_vec(),
        ColumnDefault::Float(f) => f.to_bits().to_le_bytes().to_vec(),
        ColumnDefault::Symbol(s) => interner.intern(s)?.to_le_bytes().to_vec(),
        ColumnDefault::Timestamp(n) => n.to_le_bytes().to_vec(),
        ColumnDefault::Numeric(d) => match d.to_fixed_coeff(def.typmod)? {
            FixedCoeff::F8(c) => c.to_le_bytes().to_vec(),
            FixedCoeff::F16(c) => c.to_le_bytes().to_vec(),
        },
        ColumnDefault::Uuid(u) => u.as_bytes().to_vec(),
        ColumnDefault::NextVal(_) => {
            return Err(Error::Unsupported(
                "ADD COLUMN with a serial default is not supported".to_string(),
            ));
        }
    })
}

/// Blob record bytes of one variable-numeric default value: the
/// payload a REPAIR var-pair fill repeats per row (empty for a
/// NULL default — NULL rows are zero-length spans). Var-tier
/// values are `to_var_blob` records, NOT fixed-tier coeffs, and
/// var columns have no materialisable fixed width.
pub(super) fn var_default_record(
    def: &ColumnDef,
    default: &Option<ColumnDefault>,
) -> Result<Vec<u8>> {
    match default {
        None => Ok(Vec::new()),
        Some(ColumnDefault::Numeric(d)) => {
            Ok(decimal_for_var_target(def, d.clone())?.to_var_blob())
        }
        Some(other) => Err(type_err(format!(
            "default for variable column {:?} has type {}, expected NUMERIC",
            def.name,
            other.ty().as_str()
        ))),
    }
}

pub(super) fn write_repeated(file: &mut File, row: &[u8], count: usize) -> Result<()> {
    if count == 0 || row.is_empty() {
        return Ok(());
    }
    let target = (CHUNK_ROWS * row.len()).min(1 << 20).max(row.len());
    let mut block = Vec::with_capacity(target);
    while block.len() < target {
        block.extend_from_slice(row);
    }
    let mut remaining = count;
    while remaining > 0 {
        let n = remaining.min(block.len() / row.len());
        file.write_all(&block[..n * row.len()])?;
        remaining -= n;
    }
    Ok(())
}

/// Serialise one converted `ColumnData` chunk to file bytes,
/// interning `SymbolStr` values (USING outputs).
pub(super) fn column_data_to_bytes(col: &ColumnData, interner: &Interner) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    match col {
        ColumnData::Bool(v) => out.extend_from_slice(v),
        ColumnData::Short(v) => {
            for n in v {
                out.extend_from_slice(&n.to_le_bytes());
            }
        }
        ColumnData::Int(v) => {
            for n in v {
                out.extend_from_slice(&n.to_le_bytes());
            }
        }
        ColumnData::Long(v) => {
            for n in v {
                out.extend_from_slice(&n.to_le_bytes());
            }
        }
        ColumnData::Real(v) => {
            for f in v {
                out.extend_from_slice(&f.to_bits().to_le_bytes());
            }
        }
        ColumnData::Float(v) => {
            for f in v {
                out.extend_from_slice(&f.to_bits().to_le_bytes());
            }
        }
        ColumnData::Timestamp(v) => {
            for n in v {
                out.extend_from_slice(&n.to_le_bytes());
            }
        }
        ColumnData::Symbol(v) => {
            for idx in v {
                out.extend_from_slice(&idx.to_le_bytes());
            }
        }
        ColumnData::SymbolStr(v) => {
            for s in v {
                let idx = match s {
                    Some(s) => interner.intern(s)?,
                    None => SYMBOL_NULL,
                };
                out.extend_from_slice(&idx.to_le_bytes());
            }
        }
        ColumnData::Numeric8(v) => {
            for n in v {
                out.extend_from_slice(&n.to_le_bytes());
            }
        }
        ColumnData::Numeric16(v) => {
            for n in v {
                out.extend_from_slice(&n.to_le_bytes());
            }
        }
        ColumnData::NumericVar(_) => {
            // Variable targets are materialised by `write_var_pair` /
            // `append_var_pair` at the build level (task N7); a single
            // output byte stream cannot carry an (offsets, blob) pair.
            // Refuse here rather than silently write offsets only.
            return Err(Error::Unsupported(
                "numeric-var pair reached the single-stream ALTER writer".into(),
            ));
        }
        ColumnData::Uuid(v) => {
            for u in v {
                out.extend_from_slice(u.as_bytes());
            }
        }
    }
    Ok(out)
}
