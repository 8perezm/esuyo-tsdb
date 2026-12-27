use super::*;

/// Encode one array element's text leaf in the element type's binary
/// format (the bytes after the per-element length prefix).
fn put_pg_binary_array_elem(
    buf: &mut BytesMut,
    array_oid: u32,
    leaf: &str,
    zone: &crate::sql::tz::Zone,
) {
    match array_oid {
        1000 => buf.put_u8(u8::from(
            leaf.eq_ignore_ascii_case("t") || leaf.eq_ignore_ascii_case("true"),
        )),
        1005 => buf.put_i16(leaf.parse::<i64>().unwrap_or(0) as i16),
        1007 => buf.put_i32(leaf.parse::<i64>().unwrap_or(0) as i32),
        1016 | 1020 => buf.put_i64(leaf.parse::<i64>().unwrap_or(0)),
        1021 => buf.put_f32(leaf.parse::<f32>().unwrap_or(0.0)),
        1022 => buf.put_f64(leaf.parse::<f64>().unwrap_or(0.0)),
        1009 | 1015 | 1014 | 1003 | 1002 | 199 => buf.put_slice(leaf.as_bytes()),
        1028 => buf.put_u32(leaf.parse::<u32>().unwrap_or(0)),
        1115 => {
            let us = crate::sql::value::parse_timestamp_ns(leaf)
                .map(|ns| ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US))
                .unwrap_or(0);
            buf.put_i64(us);
        }
        1182 => {
            let days = crate::sql::value::parse_date_ns(leaf)
                .map(crate::sql::value::date_to_pg_days)
                .unwrap_or(0);
            buf.put_i32(days);
        }
        1183 => {
            let us = crate::sql::value::parse_time_ns(leaf)
                .map(|ns| ns.div_euclid(1_000))
                .unwrap_or(0);
            buf.put_i64(us);
        }
        1185 => {
            let us = crate::sql::value::parse_timestamptz_ns(leaf, zone.clone())
                .map(|ns| ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US))
                .unwrap_or(0);
            buf.put_i64(us);
        }
        1187 => {
            let (us, days, months) = match crate::sql::tz::parse_interval_full(leaf) {
                Some(v) => (v.ns.div_euclid(1_000), v.days as i32, v.months as i32),
                None => (0, 0, 0),
            };
            buf.put_i64(us);
            buf.put_i32(days);
            buf.put_i32(months);
        }
        1231 => {
            if let Ok(d) = crate::decimal::Decimal::parse(leaf) {
                buf.put_slice(&d.to_pg_binary());
            }
        }
        2951 => match crate::uuid::Uuid::parse(leaf) {
            Ok(u) => buf.put_slice(u.as_bytes()),
            Err(_) => buf.put_slice(&[0u8; 16]),
        },
        _ => buf.put_slice(leaf.as_bytes()),
    }
}

/// Encode a PostgreSQL array-literal text value in the binary array
/// wire format: dimension count, has-nulls flag, element type OID,
/// per-dimension size and lower bound (1), then per element a length
/// prefix (`-1` for NULL) and the element's binary representation.
/// Falls back to the raw text bytes for unparseable input (defensive;
/// the engine only ever stores canonical array-literal text here).
fn put_pg_binary_array(
    buf: &mut BytesMut,
    array_oid: u32,
    text: &str,
    zone: &crate::sql::tz::Zone,
) {
    let Some(elem_oid) = pg_array_elem_oid(array_oid) else {
        buf.put_slice(text.as_bytes());
        return;
    };
    let Some(node) = crate::sql::array_value::parse_nested(text) else {
        buf.put_slice(text.as_bytes());
        return;
    };
    let shape = crate::sql::array_value::uniform_shape(&node).unwrap_or_default();
    let leaves = crate::sql::array_value::leaves(&node);
    if shape.is_empty() || shape.as_slice() == [0] {
        buf.put_i32(0); // ndims
        buf.put_i32(0); // has-nulls
        buf.put_i32(elem_oid as i32);
        return;
    }
    buf.put_i32(shape.len() as i32);
    buf.put_i32(i32::from(leaves.iter().any(|l| l.is_none())));
    buf.put_i32(elem_oid as i32);
    for dim in &shape {
        buf.put_i32(*dim as i32);
        buf.put_i32(1); // lower bound
    }
    for leaf in leaves {
        match leaf {
            None => buf.put_i32(-1),
            Some(s) => {
                let mut elem = BytesMut::new();
                put_pg_binary_array_elem(&mut elem, array_oid, &s, zone);
                buf.put_i32(elem.len() as i32);
                buf.put_slice(&elem);
            }
        }
    }
}

pub(super) fn fields_from_result_set(rs: &ResultSet, format: Option<&Format>) -> Vec<FieldInfo> {
    rs.columns
        .iter()
        .enumerate()
        .map(|(i, col)| {
            // `typlen` is the PG fixed width reported in
            // RowDescription (negative = variable-width).
            let declared = rs.column_types.get(i).copied().unwrap_or(SqlType::Null);
            // D7: a catalog view definition can carry a per-column wire
            // OID override through `ResultSet::column_oids`. OIDs with a
            // real binary encoder honour the client's requested format;
            // the rest (vectors/arrays/inet) stay text-only.
            if let Some(Some(oid)) = rs.column_oids.get(i) {
                let ty = Type::from_oid(*oid).unwrap_or(Type::TEXT);
                return FieldInfo::new(
                    rs.column_names
                        .get(i)
                        .cloned()
                        .unwrap_or_else(|| format!("column{i}")),
                    None,
                    None,
                    ty,
                    d7_field_format(*oid, format, i),
                )
                .with_type_size(-1)
                .with_type_modifier(-1);
            }
            let (ty, typlen) = match declared {
                // JSON and array results are stored in Text columns, but the
                // declared logical type carries the wire OID (114/3802/array)
                // so psycopg and other drivers decode them natively. Without
                // this override they would silently report VARCHAR.
                SqlType::Json => (Type::JSON, -1),
                SqlType::Jsonb => (Type::JSONB, -1),
                SqlType::Array(oid) => (Type::from_oid(oid).unwrap_or(Type::TEXT_ARRAY), -1),
                SqlType::TypedText(oid, _) => (
                    Type::from_oid(oid).unwrap_or(Type::VARCHAR),
                    if oid == 19 {
                        64
                    } else if oid == 22 || oid == 30 {
                        -2
                    } else {
                        -1
                    },
                ),
                // Plain text results are PG `text` (25), not varchar.
                SqlType::Text => (Type::TEXT, -1),
                _ => match col {
                    crate::ResultColumn::Bool(_) => (Type::BOOL, 1),
                    crate::ResultColumn::Short(_) => (Type::INT2, 2),
                    crate::ResultColumn::Int(_) => (Type::INT4, 4),
                    crate::ResultColumn::Long(_) => (Type::INT8, 8),
                    crate::ResultColumn::Real(_) => (Type::FLOAT4, 4),
                    crate::ResultColumn::Float(_) => (Type::FLOAT8, 8),
                    crate::ResultColumn::Numeric(_) => (Type::NUMERIC, -1),
                    crate::ResultColumn::Text(_) => (Type::VARCHAR, -1),
                    crate::ResultColumn::Symbol { .. } => (Type::VARCHAR, -1),
                    crate::ResultColumn::Timestamp(_) => (Type::TIMESTAMP, 8),
                    crate::ResultColumn::Date(_) => (Type::DATE, 4),
                    crate::ResultColumn::Time(_) => (TYPE_TIME, 8),
                    crate::ResultColumn::TimestampTz(_) => (TYPE_TIMESTAMPTZ, 8),
                    crate::ResultColumn::Interval(_) => (TYPE_INTERVAL, 16),
                    crate::ResultColumn::Uuid(_) => (Type::UUID, 16),
                },
            };
            let name = rs
                .column_names
                .get(i)
                .cloned()
                .unwrap_or_else(|| format!("column{i}"));
            let typmod = match rs.column_types.get(i) {
                Some(&SqlType::Numeric(tm)) => tm,
                Some(&SqlType::TypedText(_, tm)) => tm,
                _ => -1,
            };
            FieldInfo::new(
                name,
                None,
                None,
                ty,
                field_format_for_type(declared, format, i),
            )
            .with_type_size(typlen)
            .with_type_modifier(typmod)
        })
        .collect()
}

/// Rows encoded per batch by [`RowBatchStream`]: large enough to
/// amortise rayon task overhead, small enough that the batch copy is
/// a bounded (~hundreds of KiB for typical rows) slice of the result,
/// never proportional to the total row count.
const ROW_BATCH_ROWS: usize = 4096;
/// Below this many remaining rows in a batch, encode sequentially
/// (rayon task overhead would dominate).
pub(super) const ROW_BATCH_PARALLEL_MIN: usize = 1024;

/// `fmt::Write` adapter over a `BytesMut` so std's float `Display`
/// (the exact algorithm `format_float`/`Value::to_text` used via
/// `format!`) can write straight into the row buffer with no
/// intermediate `String` allocation. Byte-identical by construction:
/// same formatter, different destination.
struct BytesMutWriter<'a>(&'a mut BytesMut);

impl std::fmt::Write for BytesMutWriter<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0.put_slice(s.as_bytes());
        Ok(())
    }
}

/// Append `v` in decimal, no allocation. Byte-identical to
/// `i64::to_string()` (including `i64::MIN` via `unsigned_abs`).
fn put_i64_text(buf: &mut BytesMut, v: i64) {
    let mut tmp = [0u8; 20];
    let mut pos = tmp.len();
    let mut u = v.unsigned_abs();
    loop {
        pos -= 1;
        tmp[pos] = b'0' + (u % 10) as u8;
        u /= 10;
        if u == 0 {
            break;
        }
    }
    if v < 0 {
        buf.put_u8(b'-');
    }
    buf.put_slice(&tmp[pos..]);
}

/// Append `d` in PostgreSQL numeric text form, no allocation on
/// the common path (round 2, #312 speed: `sum(BIGINT)` under
/// FILL(LINEAR) encodes scale-0 `Small` decimals per output cell).
/// Byte-identical to `d.to_display_string()`; shapes outside the
/// fast path fall back to it.
fn put_numeric_text(buf: &mut BytesMut, d: &crate::Decimal) {
    use crate::Decimal;
    if let Decimal::Small {
        coeff,
        scale,
        dscale,
    } = d
    {
        let dsc = i64::from(*dscale).max(0);
        let scale = i64::from(*scale);
        if scale <= dsc && dsc <= 38 && scale >= -38 {
            let mag = coeff.unsigned_abs();
            if mag == 0 {
                buf.put_u8(b'0');
                if dsc > 0 {
                    buf.put_u8(b'.');
                    for _ in 0..dsc {
                        buf.put_u8(b'0');
                    }
                }
                return;
            }
            let mut tmp = [0u8; 20];
            let mut pos = tmp.len();
            let mut u = mag;
            loop {
                pos -= 1;
                tmp[pos] = b'0' + (u % 10) as u8;
                u /= 10;
                if u == 0 {
                    break;
                }
            }
            let digits = &tmp[pos..];
            let pad = (dsc - scale) as usize;
            let int_len = digits.len() as i64 - scale;
            if *coeff < 0 {
                buf.put_u8(b'-');
            }
            if int_len <= 0 {
                buf.put_u8(b'0');
            } else if (int_len as usize) <= digits.len() {
                buf.put_slice(&digits[..int_len as usize]);
            } else {
                buf.put_slice(digits);
                for _ in 0..(int_len as usize - digits.len()) {
                    buf.put_u8(b'0');
                }
            }
            if dsc > 0 {
                buf.put_u8(b'.');
                if int_len < 0 {
                    for _ in 0..(-int_len) {
                        buf.put_u8(b'0');
                    }
                    buf.put_slice(digits);
                } else if (int_len as usize) < digits.len() {
                    buf.put_slice(&digits[int_len as usize..]);
                }
                for _ in 0..pad {
                    buf.put_u8(b'0');
                }
            }
            return;
        }
    }
    buf.put_slice(d.to_display_string().as_bytes());
}

/// Append `v` zero-padded to at least `width` digits (the semantics
/// of `{:0width$}` for the non-negative values timestamps produce).
fn put_padded_u64(buf: &mut BytesMut, v: u64, width: usize) {
    let mut tmp = [0u8; 20];
    let mut pos = tmp.len();
    let mut u = v;
    loop {
        pos -= 1;
        tmp[pos] = b'0' + (u % 10) as u8;
        u /= 10;
        if u == 0 {
            break;
        }
    }
    let digits = tmp.len() - pos;
    for _ in digits..width {
        buf.put_u8(b'0');
    }
    buf.put_slice(&tmp[pos..]);
}

/// Append a year with `{:04}` semantics: zero-padded to total width
/// 4, sign included for negative years (`-1` -> `-001`).
fn put_year(buf: &mut BytesMut, year: i64) {
    if year >= 0 {
        put_padded_u64(buf, year as u64, 4);
    } else {
        buf.put_u8(b'-');
        put_padded_u64(buf, year.unsigned_abs(), 3);
    }
}

fn civil_from_days_pg(days: i64) -> (i64, u32, u32) {
    if let Some(v) = PG_CIVIL_CACHE.with(|c| {
        let (valid, d, y, m, dd) = c.get();
        if valid && d == days {
            Some((y, m, dd))
        } else {
            None
        }
    }) {
        return v;
    }
    let v = crate::sql::value::civil_from_days(days);
    PG_CIVIL_CACHE.with(|c| c.set((true, days, v.0, v.1, v.2)));
    v
}

/// Append a timestamp in the text protocol form, PostgreSQL-style:
/// up to 6 fractional digits by default with trailing zeros trimmed
/// (fraction omitted when zero), or up to 9 digits (trailing zeros
/// still trimmed) when the session opted into
/// `SET esuyo_timestamp_precision = 9`. Same euclid split and civil
/// conversion as `format_timestamp_ns_precision`, digits written
/// directly. Binary results never call this function.
fn put_timestamp_text(buf: &mut BytesMut, ns: i64, digits: usize) {
    let days = ns.div_euclid(crate::sql::value::NS_PER_DAY);
    let rem = ns.rem_euclid(crate::sql::value::NS_PER_DAY);
    let (year, month, day) = civil_from_days_pg(days);
    let secs = rem / 1_000_000_000;
    let sub_ns = rem % 1_000_000_000;
    put_year(buf, year);
    buf.put_u8(b'-');
    put_padded_u64(buf, u64::from(month), 2);
    buf.put_u8(b'-');
    put_padded_u64(buf, u64::from(day), 2);
    buf.put_u8(b' ');
    put_padded_u64(buf, (secs / 3600) as u64, 2);
    buf.put_u8(b':');
    put_padded_u64(buf, ((secs % 3600) / 60) as u64, 2);
    buf.put_u8(b':');
    put_padded_u64(buf, (secs % 60) as u64, 2);
    if digits > 0 {
        let take = digits.min(9);
        let mut frac = [b'0'; 9];
        let mut v = sub_ns as u64;
        for i in (0..9).rev() {
            frac[i] = b'0' + (v % 10) as u8;
            v /= 10;
        }
        let mut end = take;
        while end > 0 && frac[end - 1] == b'0' {
            end -= 1;
        }
        if end > 0 {
            buf.put_u8(b'.');
            buf.put_slice(&frac[..end]);
        }
    }
}

/// Append a finite-or-infinite float exactly like
/// `crate::sql::value::format_float`: infinities use PG spelling,
/// finite values go through std `Display` (identical bytes to
/// `format!("{v}")`, written into `buf` instead of a fresh `String`).
/// NaN renders as `NaN` here to match `format_float`; callers that
/// follow `Value::to_text` semantics treat NaN as NULL before
/// calling (see `encode_field` / `encode_field_from_column`).
fn put_f64_text(buf: &mut BytesMut, v: f64) {
    // Single source of truth: PostgreSQL float8 text rendering
    // (scientific thresholds, `NaN`/`Infinity` spellings, `-0` -> `0`).
    let _ = crate::sql::value::write_float(v, &mut BytesMutWriter(buf));
}

/// Initial per-row buffer capacity: 4 bytes of length prefix plus a
/// format-appropriate allowance per column. One allocation per row
/// instead of the BytesMut::new() growth sequence; overshooting a
/// little is cheaper than reallocating mid-row.
pub(super) fn row_capacity_hint(fields: &[FieldInfo]) -> usize {
    fields
        .iter()
        .map(|f| {
            4 + if f.format() == FieldFormat::Binary {
                match f.datatype().oid() {
                    // BOOL, INT8, FLOAT8, TIMESTAMP (all fixed width)
                    16 => 1,
                    20 | 701 | 1114 => 8,
                    1082 => 4, // DATE: signed 32-bit days
                    _ => 16,
                }
            } else {
                match f.datatype().oid() {
                    16 => 1,    // BOOL: t/f
                    20 => 20,   // INT8: up to 20 digits
                    701 => 24,  // FLOAT8: Display output
                    1114 => 30, // TIMESTAMP: 26 chars
                    1082 => 12, // DATE: YYYY-MM-DD
                    _ => 16,    // VARCHAR: short-symbol allowance
                }
            }
        })
        .sum()
}

fn encode_row_bytes(
    values: &[Value],
    fields: &[FieldInfo],
    digits: usize,
    zone: crate::sql::tz::Zone,
    interval_style: crate::sql::tz::IntervalStyle,
) -> DataRowOwned {
    // NOTE: pgwire's DataRow encoder writes the field count itself;
    // `data` here holds only the per-column (length, bytes) pairs.
    let mut buf = BytesMut::with_capacity(row_capacity_hint(fields));
    for (idx, field) in fields.iter().enumerate() {
        let value = values.get(idx).unwrap_or(&Value::Null);
        encode_field(&mut buf, value, field, digits, zone.clone(), interval_style);
    }
    DataRowOwned { data: buf }
}

/// Encode one binary element of a PostgreSQL array into `out`.
fn encode_binary_elem(out: &mut BytesMut, s: &str, elem_oid: u32) -> bool {
    match elem_oid {
        16 => match s.trim().to_ascii_lowercase().as_str() {
            "t" | "true" | "1" => out.put_u8(1),
            "f" | "false" | "0" => out.put_u8(0),
            _ => return false,
        },
        21 => match s.trim().parse::<i16>() {
            Ok(v) => out.put_i16(v),
            Err(_) => return false,
        },
        23 => match s.trim().parse::<i32>() {
            Ok(v) => out.put_i32(v),
            Err(_) => return false,
        },
        20 => match s.trim().parse::<i64>() {
            Ok(v) => out.put_i64(v),
            Err(_) => return false,
        },
        26 => match s.trim().parse::<u32>() {
            Ok(v) => out.put_u32(v),
            Err(_) => return false,
        },
        700 => match s.trim().parse::<f32>() {
            Ok(v) => out.put_f32(v),
            Err(_) => return false,
        },
        701 => match s.trim().parse::<f64>() {
            Ok(v) => out.put_f64(v),
            Err(_) => return false,
        },
        2950 => {
            let hex: Vec<u8> = s
                .chars()
                .filter(|c| *c != '-')
                .collect::<String>()
                .into_bytes();
            if hex.len() != 32 {
                return false;
            }
            for pair in hex.chunks(2) {
                let hi = (pair[0] as char).to_digit(16);
                let lo = (pair[1] as char).to_digit(16);
                match (hi, lo) {
                    (Some(h), Some(l)) => out.put_u8(((h << 4) | l) as u8),
                    _ => return false,
                }
            }
        }
        25 | 1042 | 1043 | 19 | 18 | 114 => out.put_slice(s.as_bytes()),
        3802 => {
            out.put_u8(1);
            out.put_slice(s.as_bytes());
        }
        _ => return false,
    }
    true
}

/// Encode PostgreSQL binary array (1-dimension; empty input -> ndim 0).
fn encode_binary_array_into(out: &mut BytesMut, text: &str, elem_oid: u32) -> bool {
    let elems = match crate::sql::expr::parse_pg_array_literal(text) {
        Ok(e) => e,
        Err(_) => return false,
    };
    let ndim: i32 = if elems.is_empty() { 0 } else { 1 };
    let hasnull: i32 = if elems.iter().any(|e| e.is_none()) {
        1
    } else {
        0
    };
    out.put_i32(ndim);
    out.put_i32(hasnull);
    out.put_u32(elem_oid);
    if ndim == 0 {
        return true;
    }
    out.put_i32(elems.len() as i32);
    out.put_i32(1);
    for e in elems {
        match e {
            None => out.put_i32(-1),
            Some(s) => {
                let mut elem = BytesMut::new();
                if !encode_binary_elem(&mut elem, &s, elem_oid) {
                    return false;
                }
                out.put_i32(elem.len() as i32);
                out.put_slice(&elem);
            }
        }
    }
    true
}

/// Encode a text-held value in binary according to the field OID: jsonb gets
/// its version byte, arrays get the array binary layout, everything else is
/// raw UTF-8 bytes. Returns false when the value cannot be encoded (the
/// caller then emits NULL rather than malformed bytes).
pub(super) fn encode_binary_text_value(buf: &mut BytesMut, s: &str, oid: u32) -> bool {
    if oid == 3802 {
        buf.put_u8(1);
        buf.put_slice(s.as_bytes());
        return true;
    }
    if let Some(elem_oid) = array_elem_oid(oid) {
        let mut tmp = BytesMut::new();
        if !encode_binary_array_into(&mut tmp, s, elem_oid) {
            return false;
        }
        buf.put_slice(&tmp);
        return true;
    }
    buf.put_slice(s.as_bytes());
    true
}

pub(super) fn encode_field(
    buf: &mut BytesMut,
    value: &Value,
    field: &FieldInfo,
    digits: usize,
    zone: crate::sql::tz::Zone,
    interval_style: crate::sql::tz::IntervalStyle,
) {
    let pos = buf.len();
    buf.put_i32(-1);
    let mut is_null = false;
    if field.format() == FieldFormat::Binary {
        match value {
            Value::Null => is_null = true,
            Value::Bool(b) => buf.put_u8(if *b { 1 } else { 0 }),
            // Narrow wire types encode at their own width/OID. D7 catalog
            // OID columns (oid/xid/cid) are 4-byte unsigned integers in PG
            // binary; asyncpg requests binary for them and would otherwise
            // read 8 bytes as a 4-byte uint (buffer underrun).
            Value::Long(v) => match field.datatype().oid() {
                21 => buf.put_i16(*v as i16),      // int2
                23 => buf.put_i32(*v as i32),      // int4
                26..=28 => buf.put_u32(*v as u32), // oid / cid / xid
                _ => buf.put_i64(*v),
            },
            Value::Float(v) => match *field.datatype() {
                Type::FLOAT4 => buf.put_f32(*v as f32),
                _ => buf.put_f64(*v),
            },
            // Array-typed fields carry PG array-literal text; in
            // binary format they must be re-encoded as real PG
            // binary arrays, not sent as raw text bytes (H6).
            // jsonb gets its version byte (M1) via the text encoder.
            Value::Text(s) => {
                let oid = field.datatype().oid();
                if oid == 3802 {
                    if !encode_binary_text_value(buf, s, oid) {
                        is_null = true;
                    }
                } else if array_binary_encodable(oid) {
                    put_pg_binary_array(buf, oid, s, &zone);
                } else {
                    buf.put_slice(s.as_bytes());
                }
            }
            Value::Timestamp(ns) | Value::TimestampTz(ns) => {
                let us = ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US);
                buf.put_i64(us);
            }
            // PG binary TIME is microseconds since midnight.
            Value::Time(ns) => buf.put_i64(ns.div_euclid(1_000)),
            // PG binary INTERVAL: time-us i64, days i32, months i32.
            Value::Interval(iv) => {
                buf.put_i64(iv.ns.div_euclid(1_000));
                buf.put_i32(iv.days as i32);
                buf.put_i32(iv.months as i32);
            }
            // PostgreSQL binary DATE is 4 bytes: days since 2000-01-01.
            Value::Date(ns) => buf.put_i32(crate::sql::value::date_to_pg_days(*ns)),
            Value::Numeric(d) => buf.put_slice(&d.to_pg_binary()),
            // A stored all-zero UUID is SQL NULL on every output path;
            // binary format must send a -1 length, not 16 zero bytes.
            Value::Uuid(u) if u.is_null() => is_null = true,
            Value::Uuid(u) => buf.put_slice(u.as_bytes()),
        }
    } else {
        // Byte-identical to the old `value.to_text()` route, but with
        // no per-cell String allocation. A computed float NaN is a
        // genuine value (`NaN` text / NaN bits), not NULL (H7).
        match value {
            Value::Null => is_null = true,
            Value::Bool(b) => buf.put_u8(if *b { b't' } else { b'f' }),
            Value::Long(v) => put_i64_text(buf, *v),
            Value::Float(v) => put_f64_text(buf, *v),
            Value::Text(s) => buf.put_slice(s.as_bytes()),
            Value::Timestamp(ns) => put_timestamp_text(buf, *ns, digits),
            Value::TimestampTz(ns) => buf.put_slice(
                crate::sql::value::format_timestamptz_ns_precision(*ns, zone, digits).as_bytes(),
            ),
            Value::Time(ns) => {
                buf.put_slice(crate::sql::value::format_time_ns_precision(*ns, digits).as_bytes())
            }
            Value::Interval(iv) => buf
                .put_slice(crate::sql::tz::format_interval_pg_with(*iv, interval_style).as_bytes()),
            Value::Date(ns) => buf.put_slice(crate::sql::value::format_date_ns(*ns).as_bytes()),
            Value::Numeric(d) => put_numeric_text(buf, d),
            Value::Uuid(u) if u.is_null() => is_null = true,
            Value::Uuid(u) => buf.put_slice(u.to_string().as_bytes()),
        }
    }
    if !is_null {
        let len = i32::try_from(buf.len() - pos - 4).unwrap_or(i32::MAX);
        if let Some(slot) = buf.get_mut(pos..pos + 4) {
            slot.copy_from_slice(&len.to_be_bytes());
        }
    }
}

#[allow(dead_code)] // reference form used by the in-file encoder tests
pub(super) fn row_stream(
    rs: ResultSet,
    fields: Vec<FieldInfo>,
    digits: usize,
    zone: crate::sql::tz::Zone,
    interval_style: crate::sql::tz::IntervalStyle,
) -> impl futures::Stream<Item = PgWireResult<pgwire::messages::data::DataRow>> + Send + 'static {
    RowBatchStream::new(rs, fields, digits, zone, interval_style)
}

/// Batch row stream for [`QueryResponse`]: rows are encoded
/// [`ROW_BATCH_ROWS`] at a time (in parallel on rayon for large
/// batches) into a bounded buffer, then yielded one `DataRow` per
/// poll in order. Polling a buffered row is just a `mem::take`, so
/// pgwire's per-row feed loop no longer pays an async-unfold step
/// plus a full encode between every socket-buffer flush.
///
/// Semantics are unchanged from the old per-row unfold stream:
/// rows come out in result order, one `DataRow` each, and a
/// partially consumed stream (portal suspension via
/// `send_partial_query_response`) keeps its buffered batch and
/// resumes at the next row. Memory beyond the `ResultSet` itself
/// is one batch of encoded rows.
struct RowBatchStream {
    rs: Option<Arc<ResultSet>>,
    idx: usize,
    pub(super) fields: Arc<Vec<FieldInfo>>,
    field_count: i16,
    hint: usize,
    pub(super) batch: Vec<BytesMut>,
    batch_pos: usize,
    /// Text-format fractional digits for TIMESTAMP cells (6 default,
    /// 9 when the session opted into lossless export). Copied once at
    /// response construction so encoding stays allocation-free.
    digits: usize,
    /// Session zone for TIMESTAMPTZ text rendering.
    pub(super) zone: crate::sql::tz::Zone,
    /// Session intervalstyle captured once per statement (#262):
    /// carried by value (Copy) so parallel encoding never reads the
    /// pool thread's `SESSION_INTERVAL_STYLE` TLS.
    interval_style: crate::sql::tz::IntervalStyle,
    /// Live session for suspended portals (#267): PostgreSQL
    /// re-reads `intervalstyle` at each Execute/fetch of a portal,
    /// so rows not yet delivered when the style changes render in
    /// the style current at the later fetch. `None` (tests,
    /// embedded callers) freezes the captured style as before.
    live_session: Option<Arc<std::sync::Mutex<SessionState>>>,
    /// Row index of the first row in the buffered `batch`, and the
    /// style that batch was encoded with. Both let `poll_next`
    /// discard an undelivered batch tail encoded under a superseded
    /// style and re-encode it from `batch_start + batch_pos`.
    batch_start: usize,
    batch_style: crate::sql::tz::IntervalStyle,
}

impl RowBatchStream {
    pub(super) fn new(
        rs: ResultSet,
        fields: Vec<FieldInfo>,
        digits: usize,
        zone: crate::sql::tz::Zone,
        interval_style: crate::sql::tz::IntervalStyle,
    ) -> Self {
        let hint = row_capacity_hint(&fields);
        let field_count = i16::try_from(fields.len()).unwrap_or(i16::MAX);
        RowBatchStream {
            rs: Some(Arc::new(rs)),
            idx: 0,
            fields: Arc::new(fields),
            field_count,
            hint,
            batch: Vec::new(),
            batch_pos: 0,
            digits,
            zone,
            interval_style,
            live_session: None,
            batch_start: 0,
            batch_style: interval_style,
        }
    }

    /// Attach the live session so a suspended portal re-reads
    /// `intervalstyle` per fetch (#267, matching PostgreSQL).
    fn with_live_session(mut self, session: Arc<std::sync::Mutex<SessionState>>) -> Self {
        self.live_session = Some(session);
        self
    }

    /// Encode the next batch (`idx..idx+n`) and buffer it.
    fn fill_batch(&mut self) {
        let rs = match self.rs.clone() {
            Some(rs) => rs,
            None => return,
        };
        let total = rs.row_count();
        debug_assert!(self.idx < total);
        let end = (self.idx + ROW_BATCH_ROWS).min(total);
        // Suspended portal (#267): re-read the style for every new
        // batch so a fetch after an intervening SET renders in the
        // style current at that Execute, as PostgreSQL does.
        if let Some(sess) = &self.live_session {
            self.interval_style = resolve_session_interval_style(sess);
        }
        self.batch_start = self.idx;
        self.batch_style = self.interval_style;
        let fields = &self.fields;
        let hint = self.hint;
        let digits = self.digits;
        let zone = self.zone.clone();
        let interval_style = self.interval_style;
        let batch: Vec<BytesMut> = if end - self.idx >= ROW_BATCH_PARALLEL_MIN {
            (self.idx..end)
                .into_par_iter()
                .map(|i| {
                    encode_row_with_hint(&rs, i, fields, hint, digits, zone.clone(), interval_style)
                        .data
                })
                .collect()
        } else {
            (self.idx..end)
                .map(|i| {
                    encode_row_with_hint(&rs, i, fields, hint, digits, zone.clone(), interval_style)
                        .data
                })
                .collect()
        };
        self.batch = batch;
        self.batch_pos = 0;
        self.idx = end;
    }
}

impl futures::Stream for RowBatchStream {
    type Item = PgWireResult<pgwire::messages::data::DataRow>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        loop {
            if self.batch_pos < self.batch.len() {
                // Suspended portal (#267): if the session style
                // changed since this batch was encoded (an
                // intervening SET between Executes), discard the
                // undelivered tail and re-encode it in the current
                // style. Rows already delivered keep the old style,
                // exactly as PostgreSQL renders a portal fetch.
                if let Some(sess) = &self.live_session {
                    let current = resolve_session_interval_style(sess);
                    if current != self.batch_style {
                        self.idx = self.batch_start + self.batch_pos;
                        self.batch.clear();
                        self.batch_pos = 0;
                        self.interval_style = current;
                        continue;
                    }
                }
                let pos = self.batch_pos;
                let data = std::mem::take(&mut self.batch[pos]);
                self.batch_pos += 1;
                if self.batch_pos == self.batch.len() {
                    // Keep the Vec allocation (bounded by batch size);
                    // the per-row buffers were taken out above.
                    self.batch.clear();
                    self.batch_pos = 0;
                }
                return std::task::Poll::Ready(Some(Ok(pgwire::messages::data::DataRow::new(
                    data,
                    self.field_count,
                ))));
            }
            let Some(rs) = self.rs.as_ref() else {
                return std::task::Poll::Ready(None);
            };
            if self.idx >= rs.row_count() {
                // Release the result set as soon as the last batch is
                // drained instead of holding it until the stream is
                // dropped by the caller.
                self.rs = None;
                return std::task::Poll::Ready(None);
            }
            self.fill_batch();
        }
    }
}

/// Encode one field directly from its result column. Every column
/// kind is written straight from the borrowed cell (no `Value`
/// materialisation, no `to_text()` String): text/symbol cells from
/// the borrowed `&str`, numbers/timestamps via the allocation-free
/// writers above. Bytes are identical to the old route
/// (`column_value(col, i).to_text()` for non-text kinds), including
/// float NaN as NULL in text format and raw f64 bits in binary.
pub(super) fn encode_field_from_column(
    buf: &mut BytesMut,
    col: &crate::ResultColumn,
    row_idx: usize,
    field: &FieldInfo,
    digits: usize,
    zone: crate::sql::tz::Zone,
    interval_style: crate::sql::tz::IntervalStyle,
) {
    let pos = buf.len();
    buf.put_i32(-1);
    let mut is_null = false;
    if field.format() == FieldFormat::Binary {
        match col {
            crate::ResultColumn::Bool(v) => match v.get(row_idx).copied().flatten() {
                Some(b) => buf.put_u8(if b { 1 } else { 0 }),
                None => is_null = true,
            },
            crate::ResultColumn::Short(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => buf.put_i16(x),
                None => is_null = true,
            },
            crate::ResultColumn::Int(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => buf.put_i32(x),
                None => is_null = true,
            },
            crate::ResultColumn::Long(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => match field.datatype().oid() {
                    // D7 oid/xid/cid catalog columns are 4-byte uints in
                    // PostgreSQL binary; int2/int4 catalog columns encode at
                    // their real width too.
                    21 => buf.put_i16(x as i16),
                    23 => buf.put_i32(x as i32),
                    26..=28 => buf.put_u32(x as u32),
                    _ => buf.put_i64(x),
                },
                None => is_null = true,
            },
            crate::ResultColumn::Real(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => buf.put_f32(x),
                None => is_null = true,
            },
            crate::ResultColumn::Float(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => buf.put_f64(x),
                None => is_null = true,
            },
            crate::ResultColumn::Timestamp(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => {
                    let us = ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US);
                    buf.put_i64(us);
                }
                None => is_null = true,
            },
            crate::ResultColumn::TimestampTz(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => {
                    let us = ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US);
                    buf.put_i64(us);
                }
                None => is_null = true,
            },
            crate::ResultColumn::Time(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => buf.put_i64(ns.div_euclid(1_000)),
                None => is_null = true,
            },
            crate::ResultColumn::Interval(v) => match v.get(row_idx) {
                Some(Some(iv)) => {
                    buf.put_i64(iv.ns.div_euclid(1_000));
                    buf.put_i32(iv.days as i32);
                    buf.put_i32(iv.months as i32);
                }
                _ => is_null = true,
            },
            crate::ResultColumn::Date(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => buf.put_i32(crate::sql::value::date_to_pg_days(ns)),
                None => is_null = true,
            },
            crate::ResultColumn::Numeric(v) => match v.get(row_idx) {
                Some(Some(d)) => buf.put_slice(&d.to_pg_binary()),
                _ => is_null = true,
            },
            crate::ResultColumn::Text(_) | crate::ResultColumn::Symbol { .. } => {
                match col.as_text_at(row_idx) {
                    Some(Some(s)) => {
                        // Array-typed fields carry PG array-literal
                        // text; binary format needs the real PG
                        // binary array encoding (H6). jsonb gets its
                        // version byte (M1).
                        let oid = field.datatype().oid();
                        if oid == 3802 {
                            if !encode_binary_text_value(buf, s, oid) {
                                is_null = true;
                            }
                        } else if array_binary_encodable(oid) {
                            put_pg_binary_array(buf, oid, s, &zone);
                        } else {
                            buf.put_slice(s.as_bytes());
                        }
                    }
                    _ => is_null = true,
                }
            }
            crate::ResultColumn::Uuid(v) => match v.get(row_idx).copied().flatten() {
                Some(u) => buf.put_slice(u.as_bytes()),
                None => is_null = true,
            },
        }
    } else {
        match col {
            crate::ResultColumn::Text(_) | crate::ResultColumn::Symbol { .. } => {
                match col.as_text_at(row_idx) {
                    Some(Some(s)) => buf.put_slice(s.as_bytes()),
                    _ => is_null = true,
                }
            }
            crate::ResultColumn::Bool(v) => match v.get(row_idx).copied().flatten() {
                Some(b) => buf.put_u8(if b { b't' } else { b'f' }),
                None => is_null = true,
            },
            crate::ResultColumn::Short(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => put_i64_text(buf, i64::from(x)),
                None => is_null = true,
            },
            crate::ResultColumn::Int(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => put_i64_text(buf, i64::from(x)),
                None => is_null = true,
            },
            // Shortest round-trip text of the `f32`, not of its `f64` widening.
            crate::ResultColumn::Real(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => buf.put_slice(crate::sql::value::format_real(x).as_bytes()),
                None => is_null = true,
            },
            crate::ResultColumn::Long(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => put_i64_text(buf, x),
                None => is_null = true,
            },
            crate::ResultColumn::Float(v) => match v.get(row_idx).copied().flatten() {
                // Computed NaN is a genuine value (H7); storage NULLs
                // already arrive as `None`.
                Some(x) => put_f64_text(buf, x),
                None => is_null = true,
            },
            crate::ResultColumn::Timestamp(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => put_timestamp_text(buf, ns, digits),
                None => is_null = true,
            },
            crate::ResultColumn::TimestampTz(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => buf.put_slice(
                    crate::sql::value::format_timestamptz_ns_precision(ns, zone, digits).as_bytes(),
                ),
                None => is_null = true,
            },
            crate::ResultColumn::Time(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => buf
                    .put_slice(crate::sql::value::format_time_ns_precision(ns, digits).as_bytes()),
                None => is_null = true,
            },
            crate::ResultColumn::Interval(v) => match v.get(row_idx) {
                Some(Some(iv)) => buf.put_slice(
                    crate::sql::tz::format_interval_pg_with(*iv, interval_style).as_bytes(),
                ),
                _ => is_null = true,
            },
            crate::ResultColumn::Date(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => buf.put_slice(crate::sql::value::format_date_ns(ns).as_bytes()),
                None => is_null = true,
            },
            crate::ResultColumn::Numeric(v) => match v.get(row_idx) {
                Some(Some(d)) => put_numeric_text(buf, d),
                _ => is_null = true,
            },
            crate::ResultColumn::Uuid(v) => match v.get(row_idx).copied().flatten() {
                Some(u) => buf.put_slice(u.to_string().as_bytes()),
                None => is_null = true,
            },
        }
    }
    if !is_null {
        let len = i32::try_from(buf.len() - pos - 4).unwrap_or(i32::MAX);
        if let Some(slot) = buf.get_mut(pos..pos + 4) {
            slot.copy_from_slice(&len.to_be_bytes());
        }
    }
}

#[allow(dead_code)] // sequential reference path exercised by tests/profiling
pub(super) fn encode_row_stream_item(
    rs: &ResultSet,
    row_idx: usize,
    fields: &[FieldInfo],
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
) -> DataRowOwned {
    encode_row_with_hint(
        rs,
        row_idx,
        fields,
        row_capacity_hint(fields),
        digits,
        crate::sql::tz::Zone::utc(),
        interval_style,
    )
}

pub(super) fn encode_row_with_hint(
    rs: &ResultSet,
    row_idx: usize,
    fields: &[FieldInfo],
    hint: usize,
    digits: usize,
    zone: crate::sql::tz::Zone,
    interval_style: crate::sql::tz::IntervalStyle,
) -> DataRowOwned {
    // NOTE: pgwire's DataRow encoder writes the field count itself;
    // `data` here holds only the per-column (length, bytes) pairs.
    let mut buf = BytesMut::with_capacity(hint);
    for (idx, field) in fields.iter().enumerate() {
        match rs.columns.get(idx) {
            Some(col) => encode_field_from_column(
                &mut buf,
                col,
                row_idx,
                field,
                digits,
                zone.clone(),
                interval_style,
            ),
            None => encode_field(
                &mut buf,
                &Value::Null,
                field,
                digits,
                zone.clone(),
                interval_style,
            ),
        }
    }
    DataRowOwned { data: buf }
}

pub(super) fn query_response(
    rs: ResultSet,
    format: Option<&Format>,
    digits: usize,
    zone: crate::sql::tz::Zone,
    interval_style: crate::sql::tz::IntervalStyle,
    live_session: Option<Arc<std::sync::Mutex<SessionState>>>,
) -> Response {
    let fields = fields_from_result_set(&rs, format);
    let schema = Arc::new(fields.clone());
    let stream = match live_session {
        // Suspended portals re-read intervalstyle per fetch (#267).
        Some(sess) => {
            RowBatchStream::new(rs, fields, digits, zone, interval_style).with_live_session(sess)
        }
        None => RowBatchStream::new(rs, fields, digits, zone, interval_style),
    };
    let mut resp = QueryResponse::new(schema, stream);
    resp.set_command_tag("SELECT");
    Response::Query(resp)
}

pub(super) fn text_query_response(
    columns: Vec<String>,
    rows: Vec<Vec<String>>,
    format: Option<&Format>,
) -> Response {
    let fields: Vec<FieldInfo> = columns
        .iter()
        .enumerate()
        .map(|(i, name)| {
            FieldInfo::new(
                name.clone(),
                None,
                None,
                Type::TEXT,
                field_format(format, i),
            )
        })
        .collect();
    let schema = Arc::new(fields.clone());
    let fields_arc = Arc::new(fields);
    let stream = futures::stream::iter(
        rows.into_iter()
            .map(move |row| {
                let values: Vec<Value> = row.into_iter().map(Value::Text).collect();
                // Eager sequential encode on this thread; values are
                // already text, so the carried style is inert here.
                let owned = encode_row_bytes(
                    &values,
                    &fields_arc,
                    6,
                    crate::sql::tz::Zone::utc(),
                    crate::sql::tz::IntervalStyle::Postgres,
                );
                Ok(pgwire::messages::data::DataRow::new(
                    owned.data,
                    i16::try_from(fields_arc.len()).unwrap_or(i16::MAX),
                ))
            })
            .collect::<Vec<_>>(),
    );
    let mut resp = QueryResponse::new(schema, stream);
    resp.set_command_tag("SELECT");
    Response::Query(resp)
}

/// Base command tag for a statement that produced a row result via
/// RETURNING. Both INSERT and DELETE keep their DML tag instead of
/// SELECT's; `None` means the statement is not a RETURNING DML (e.g. a
/// plain SELECT) and the caller leaves the default `SELECT` tag alone.
///
/// pgwire appends the row count itself (`Tag::new(tag).with_rows(n)`
/// renders `"{tag} n"`), so the returned prefix must NOT contain a count:
/// `INSERT 0` renders `INSERT 0 n`, `DELETE` renders `DELETE n` (even at
/// n = 0). Factored out so simple/extended protocol behaviour is
/// unit-testable without a live server.
pub(super) fn returning_command_tag(sql: &str) -> Option<&'static str> {
    let head = sql.trim_start();
    if head
        .get(..6)
        .is_some_and(|p| p.eq_ignore_ascii_case("insert"))
    {
        Some("INSERT 0")
    } else if head
        .get(..6)
        .is_some_and(|p| p.eq_ignore_ascii_case("delete"))
    {
        Some("DELETE")
    } else if head
        .get(..6)
        .is_some_and(|p| p.eq_ignore_ascii_case("update"))
    {
        Some("UPDATE")
    } else {
        None
    }
}

/// Whether `sql` calls a sequence function that allocates durable
/// state (`nextval`/`setval` are WAL-logged on the leader;
/// `currval` only reads session state and publishes nothing).
/// Used to decide whether a Rows-result statement by THIS session
/// published a write worth reporting to the gateway (#499 round
/// 2). Whole-word, case-insensitive; a false positive only costs
/// one extra ParameterStatus frame on a read.
pub(super) fn sql_calls_sequence_write(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    ["nextval", "setval"].iter().any(|name| {
        let mut from = 0usize;
        while let Some(pos) = lower[from..].find(name) {
            let start = from + pos;
            let end = start + name.len();
            let bytes = lower.as_bytes();
            let before_ok = start == 0
                || !(bytes[start - 1].is_ascii_alphanumeric() || bytes[start - 1] == b'_');
            let after_ok = lower[end..]
                .chars()
                .next()
                .is_none_or(|c| !c.is_ascii_alphanumeric() && c != '_');
            if before_ok && after_ok {
                return true;
            }
            from = end;
        }
        false
    })
}

pub(super) fn command_tag(tag: &str, rows_affected: u64) -> Tag {
    // PostgreSQL prints the count for INSERT, UPDATE and DELETE even
    // at 0 (`INSERT 0 0`, `UPDATE 0`, `DELETE 0`); every other tag
    // omits a zero count (design §2.4/§15). INSERT keeps its
    // three-field oid form.
    if tag == "INSERT" {
        Tag::new("INSERT")
            .with_oid(0)
            .with_rows(rows_affected as usize)
    } else if tag == "DELETE" || tag == "UPDATE" || rows_affected > 0 {
        Tag::new(tag).with_rows(rows_affected as usize)
    } else {
        Tag::new(tag)
    }
}

/// Build the exact `RowDescription` fields a materialised result would
/// report for the streaming SELECT, from the plan's output names/types.
pub(super) fn fields_from_select_plan(
    sel: &crate::sql::plan::SelectPlan,
    format: Option<&Format>,
) -> Vec<FieldInfo> {
    sel.output_names()
        .into_iter()
        .zip(sel.output_types())
        .enumerate()
        .map(|(i, (name, ty))| {
            // D7: prepared statements build RowDescription from the plan
            // (no materialised ResultSet), so consult the catalog view
            // definition here as well. Honour binary for OIDs with a real
            // encoder; the rest stay text-only.
            if let Some(oid) = crate::sql::pg_catalog_schema::wire_oid_for_column(&name, ty) {
                let pg_ty = Type::from_oid(oid).unwrap_or(Type::TEXT);
                return FieldInfo::new(name, None, None, pg_ty, d7_field_format(oid, format, i))
                    .with_type_size(-1)
                    .with_type_modifier(-1);
            }
            let (pg_ty, typlen) = match ty {
                SqlType::Bool => (Type::BOOL, 1),
                SqlType::Short => (Type::INT2, 2),
                SqlType::Int => (Type::INT4, 4),
                SqlType::Long => (Type::INT8, 8),
                SqlType::Real => (Type::FLOAT4, 4),
                SqlType::Float => (Type::FLOAT8, 8),
                SqlType::Numeric(_) => (Type::NUMERIC, -1),
                SqlType::Symbol | SqlType::Null => (Type::VARCHAR, -1),
                SqlType::Text => (Type::TEXT, -1),
                SqlType::Timestamp => (Type::TIMESTAMP, 8),
                SqlType::Date => (Type::DATE, 4),
                SqlType::Time => (TYPE_TIME, 8),
                SqlType::TimestampTz => (TYPE_TIMESTAMPTZ, 8),
                SqlType::Interval => (TYPE_INTERVAL, 16),
                SqlType::Uuid => (Type::UUID, 16),
                SqlType::Json => (Type::JSON, -1),
                SqlType::Jsonb => (Type::JSONB, -1),
                SqlType::Array(oid) => (Type::from_oid(oid).unwrap_or(Type::TEXT_ARRAY), -1),
                SqlType::TypedText(oid, _) => (
                    Type::from_oid(oid).unwrap_or(Type::VARCHAR),
                    if oid == 19 {
                        64
                    } else if oid == 22 || oid == 30 {
                        -2
                    } else {
                        -1
                    },
                ),
            };
            let typmod = match ty {
                SqlType::Numeric(tm) => tm,
                SqlType::TypedText(_, tm) => tm,
                _ => -1,
            };
            FieldInfo::new(
                name,
                None,
                None,
                pg_ty,
                field_format_for_type(ty, format, i),
            )
            .with_type_size(typlen)
            .with_type_modifier(typmod)
        })
        .collect()
}
