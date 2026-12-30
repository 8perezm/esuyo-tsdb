use super::*;

pub(super) fn pg_type_of(ty: SqlType) -> Type {
    match ty {
        SqlType::Bool => Type::BOOL,
        SqlType::Short => Type::INT2,
        SqlType::Int => Type::INT4,
        SqlType::Long => Type::INT8,
        SqlType::Real => Type::FLOAT4,
        SqlType::Float => Type::FLOAT8,
        SqlType::Symbol => Type::VARCHAR,
        // Plain text results (string literals, `lower`/`upper`/
        // `concat`/`to_char`/...) are PostgreSQL `text` (OID 25),
        // unlike dictionary-encoded symbol columns (varchar).
        SqlType::Text => Type::TEXT,
        SqlType::Timestamp => Type::TIMESTAMP,
        SqlType::Date => Type::DATE,
        SqlType::Time => TYPE_TIME,
        SqlType::TimestampTz => TYPE_TIMESTAMPTZ,
        SqlType::Interval => TYPE_INTERVAL,
        SqlType::Numeric(_) => Type::NUMERIC,
        SqlType::Uuid => Type::UUID,
        SqlType::Json => Type::JSON,
        SqlType::Jsonb => Type::JSONB,
        SqlType::Array(oid) => Type::from_oid(oid).unwrap_or(Type::TEXT_ARRAY),
        SqlType::TypedText(oid, _) => Type::from_oid(oid).unwrap_or(Type::VARCHAR),
        SqlType::Null => Type::UNKNOWN,
    }
}

/// PG `pg_type.typlen` for the type (negative = variable-width),
/// reported in RowDescription.
pub(super) fn pg_type_size(ty: SqlType) -> i16 {
    match ty {
        SqlType::Bool => 1,
        SqlType::Short => 2,
        SqlType::Int => 4,
        SqlType::Long => 8,
        SqlType::Real => 4,
        SqlType::Float => 8,
        SqlType::Symbol | SqlType::Text | SqlType::Null | SqlType::Numeric(_) => -1,
        SqlType::Timestamp => 8,
        SqlType::Date => 4,
        SqlType::Time => 8,
        SqlType::TimestampTz => 8,
        SqlType::Interval => 16,
        SqlType::Uuid => 16,
        SqlType::Json | SqlType::Jsonb | SqlType::Array(_) => -1,
        SqlType::TypedText(oid, _) => {
            if oid == 19 {
                64
            } else if oid == 22 || oid == 30 {
                -2
            } else {
                -1
            }
        }
    }
}

pub(super) fn field_format(format: Option<&Format>, idx: usize) -> FieldFormat {
    match format {
        Some(f) => {
            if f.is_binary(idx) {
                FieldFormat::Binary
            } else {
                FieldFormat::Text
            }
        }
        None => FieldFormat::Text,
    }
}

/// PostgreSQL element OID for an array type OID this engine models
/// (`1007` -> 23 for `_int4`, ...); `None` for non-encodable arrays.
/// Union of the catalog map (`_bpchar`/`_name`/`_oid`/
/// `_json`) and main's binary-array encoder map. `jsonb[]` (3807),
/// the vector array types (1006/1013) and `_inet` stay out: their
/// binary layout is not the text-leaf encoding below.
pub(super) fn pg_array_elem_oid(array_oid: u32) -> Option<u32> {
    Some(match array_oid {
        1000 => 16,        // _bool
        1002 => 18,        // _char
        1003 => 19,        // _name
        1005 => 21,        // _int2
        1007 => 23,        // _int4
        1009 => 25,        // _text
        1014 => 1042,      // _bpchar
        1015 => 1043,      // _varchar
        1016 | 1020 => 20, // _int8 (1020 is the legacy alias)
        1021 => 700,       // _float4
        1022 => 701,       // _float8
        1028 => 26,        // _oid
        1115 => 1114,      // _timestamp
        1182 => 1082,      // _date
        1183 => 1083,      // _time
        1185 => 1184,      // _timestamptz
        1187 => 1186,      // _interval
        1231 => 1700,      // _numeric
        2951 => 2950,      // _uuid
        199 => 114,        // _json
        _ => return None,
    })
}

/// Whether this engine can produce the real PostgreSQL binary wire
/// encoding for arrays of this type (element types with a text ->
/// binary element encoder below). `jsonb[]` (3807) is excluded: its
/// binary form is PostgreSQL's internal jsonb representation.
pub(super) fn array_binary_encodable(array_oid: u32) -> bool {
    pg_array_elem_oid(array_oid).is_some()
}

/// Binary format policy: `jsonb` honours a
/// binary request with the PostgreSQL version byte (1) followed by
/// the JSON text (`encode_binary_text_value`), which asyncpg's
/// binary jsonb decoder accepts. Arrays of encodable element types
/// honour the client's requested format with the real binary array
/// encoding (`put_pg_binary_array`, H6); `json`'s binary
/// representation is its raw text bytes, so it is safe to leave as
/// binary. Vector types (`int2vector`/`oidvector`) stay text.
pub(super) fn field_format_for_type(
    ty: SqlType,
    format: Option<&Format>,
    idx: usize,
) -> FieldFormat {
    match ty {
        // Vectors keep their historical text representation.
        SqlType::TypedText(oid, _) if oid == 22 || oid == 30 => FieldFormat::Text,
        // jsonb honours a binary request: the encoder emits the
        // PostgreSQL version byte (1) followed by the JSON text
        // which asyncpg/psycopg binary loaders accept.
        SqlType::Jsonb => field_format(format, idx),
        SqlType::Array(oid) if array_binary_encodable(oid) => field_format(format, idx),
        SqlType::Array(_) => FieldFormat::Text,
        _ => field_format(format, idx),
    }
}

/// Format for a D7 catalog OID override. OIDs with a real binary encoder in
/// `encode_field` honour the client's requested format so binary-only clients
/// (asyncpg) can decode them; the rest stay text (their binary layout is not
/// produced by the engine).
pub(super) fn d7_field_format(oid: u32, format: Option<&Format>, idx: usize) -> FieldFormat {
    if crate::sql::pg_catalog_schema::wire_oid_binary_safe(oid) {
        field_format(format, idx)
    } else {
        FieldFormat::Text
    }
}

// Parameter decoding ---------------------------------------------------------

fn param_error(message: String) -> ErrorInfo {
    err_info("22023", message)
}

/// Map a UUID parameter error. The all-zero sentinel is a value-bearing
/// write rejection (`22003`, like every other type's NULL sentinel), not
/// an invalid parameter value; malformed text/binary stays a parse error.
fn uuid_param_error(e: EngineError, text: bool) -> ErrorInfo {
    match e {
        EngineError::Overflow(_) => map_engine_error(&e),
        other if text => err_info("22P02", other.to_string()),
        other => param_error(other.to_string()),
    }
}

pub(super) fn infer_text_value(text: &str) -> Value {
    if let Ok(v) = text.parse::<i64>() {
        return Value::Long(v);
    }
    // N5 / decision D4 (design §8.2): untyped text parameters follow the
    // same rule as SQL literals — decimal-point/exponent text infers
    // `numeric`, not float8. Typed params (OID 700/701/1700) are decoded
    // by `decode_text`/`decode_binary` above and are unaffected.
    if text.contains('.') || text.contains('e') || text.contains('E') {
        if let Ok(d) = crate::Decimal::parse(text) {
            return Value::Numeric(d);
        }
    }
    match text.to_ascii_lowercase().as_str() {
        "t" | "true" => return Value::Bool(true),
        "f" | "false" => return Value::Bool(false),
        _ => {}
    }
    // OID 0 (`unknown`) parameters stay plain text: PostgreSQL
    // keeps them untyped and resolves the type from context (the
    // partner argument / target column) at plan time. Pre-typing
    // them here as timestamp/timestamptz broke overload resolution
    // in `age`/`date_bin` (#650). Explicit OIDs (1082/1114/1184)
    // are decoded typed in `decode_text`/`decode_binary` above.
    Value::Text(text.to_string())
}

/// Decode a PostgreSQL binary array value to its array-text form
/// (`{1,2,3}`), so a whole-array binary parameter (e.g. `unnest($1)`
/// with an int8-array OID) folds like the text-format parameter.
/// Header: ndims, flags, element OID, then per-dimension
/// (length, lower bound); elements are length-prefixed (-1 = NULL).
fn decode_binary_array(bytes: &[u8]) -> Result<Value, ErrorInfo> {
    fn be_i32(bytes: &[u8], pos: &mut usize) -> Result<i32, ErrorInfo> {
        let end = pos.checked_add(4).filter(|&e| e <= bytes.len());
        let Some(end) = end else {
            return Err(param_error("truncated binary array parameter".to_string()));
        };
        let mut arr = [0u8; 4];
        arr.copy_from_slice(&bytes[*pos..end]);
        *pos = end;
        Ok(i32::from_be_bytes(arr))
    }
    let mut pos = 0usize;
    let ndims = be_i32(bytes, &mut pos)?;
    let _flags = be_i32(bytes, &mut pos)?;
    let elem_oid = be_i32(bytes, &mut pos)? as u32;
    if !(0..=6).contains(&ndims) {
        return Err(param_error("invalid binary array dimensions".to_string()));
    }
    let mut dims: Vec<usize> = Vec::with_capacity(ndims.max(0) as usize);
    for _ in 0..ndims {
        let len = be_i32(bytes, &mut pos)?;
        let _lower = be_i32(bytes, &mut pos)?;
        if len < 0 {
            return Err(param_error("invalid binary array dimension".to_string()));
        }
        dims.push(len as usize);
    }
    let total: usize = dims.iter().product();
    let mut elems: Vec<String> = Vec::with_capacity(total.min(1 << 20));
    for _ in 0..total {
        let len = be_i32(bytes, &mut pos)?;
        if len < 0 {
            elems.push("NULL".to_string());
            continue;
        }
        let end = pos.checked_add(len as usize).filter(|&e| e <= bytes.len());
        let Some(end) = end else {
            return Err(param_error("truncated binary array element".to_string()));
        };
        let v = decode_binary(elem_oid, &bytes[pos..end])?;
        pos = end;
        let s = v.to_text().unwrap_or_default();
        let needs_quote = s.is_empty()
            || s.eq_ignore_ascii_case("NULL")
            || s.chars()
                .any(|c| matches!(c, ',' | '{' | '}' | '"' | '\\') || c.is_whitespace());
        if needs_quote {
            let escaped = s.replace('\\', "\\\\").replace('"', "\\\"");
            elems.push(format!("\"{escaped}\""));
        } else {
            elems.push(s);
        }
    }
    if dims.len() <= 1 {
        return Ok(Value::Text(format!("{{{}}}", elems.join(","))));
    }
    // Multi-dimensional: nest rows per the outermost dimension.
    let inner: usize = dims[1..].iter().product();
    let mut rows: Vec<String> = Vec::with_capacity(dims[0]);
    for r in 0..dims[0] {
        let chunk = &elems[r * inner..(r + 1) * inner];
        rows.push(format!("{{{}}}", chunk.join(",")));
    }
    Ok(Value::Text(format!("{{{}}}", rows.join(","))))
}

pub(super) fn decode_binary(oid: u32, bytes: &[u8]) -> Result<Value, ErrorInfo> {
    if crate::sql::pg_compat::is_array_oid(oid) {
        return decode_binary_array(bytes);
    }
    match oid {
        16 => {
            if bytes.len() != 1 {
                return Err(param_error(format!(
                    "invalid binary boolean length {}",
                    bytes.len()
                )));
            }
            Ok(Value::Bool(bytes.first().copied().unwrap_or(0) != 0))
        }
        21 => {
            if bytes.len() != 2 {
                return Err(param_error("invalid binary int2 length".to_string()));
            }
            let mut arr = [0u8; 2];
            arr.copy_from_slice(bytes);
            Ok(Value::Long(i16::from_be_bytes(arr) as i64))
        }
        23 => {
            if bytes.len() != 4 {
                return Err(param_error("invalid binary int4 length".to_string()));
            }
            let mut arr = [0u8; 4];
            arr.copy_from_slice(bytes);
            Ok(Value::Long(i32::from_be_bytes(arr) as i64))
        }
        // oid (26): 4-byte unsigned — the element type of the oid[]
        // parameter asyncpg binds for its codec-introspection query
        // (#665); without this arm the raw bytes fell through to the
        // UTF-8 text decode and were rejected as invalid text.
        26 => {
            if bytes.len() != 4 {
                return Err(param_error("invalid binary oid length".to_string()));
            }
            let mut arr = [0u8; 4];
            arr.copy_from_slice(bytes);
            Ok(Value::Long(u32::from_be_bytes(arr) as i64))
        }
        20 => {
            if bytes.len() != 8 {
                return Err(param_error("invalid binary int8 length".to_string()));
            }
            let mut arr = [0u8; 8];
            arr.copy_from_slice(bytes);
            Ok(Value::Long(i64::from_be_bytes(arr)))
        }
        700 => {
            if bytes.len() != 4 {
                return Err(param_error("invalid binary float4 length".to_string()));
            }
            let mut arr = [0u8; 4];
            arr.copy_from_slice(bytes);
            Ok(Value::Float(f32::from_be_bytes(arr) as f64))
        }
        701 => {
            if bytes.len() != 8 {
                return Err(param_error("invalid binary float8 length".to_string()));
            }
            let mut arr = [0u8; 8];
            arr.copy_from_slice(bytes);
            Ok(Value::Float(f64::from_be_bytes(arr)))
        }
        1114 | 1184 => {
            if bytes.len() != 8 {
                return Err(param_error("invalid binary timestamp length".to_string()));
            }
            let mut arr = [0u8; 8];
            arr.copy_from_slice(bytes);
            let us = i64::from_be_bytes(arr);
            let total_us = us
                .checked_add(PG_EPOCH_US)
                .ok_or_else(|| param_error("timestamp out of range".to_string()))?;
            let ns = total_us
                .checked_mul(1_000)
                .ok_or_else(|| param_error("timestamp out of range".to_string()))?;
            Ok(if oid == 1184 {
                Value::TimestampTz(ns)
            } else {
                Value::Timestamp(ns)
            })
        }
        1083 => {
            if bytes.len() != 8 {
                return Err(param_error("invalid binary time length".to_string()));
            }
            let mut arr = [0u8; 8];
            arr.copy_from_slice(bytes);
            let us = i64::from_be_bytes(arr);
            let ns = us
                .checked_mul(1_000)
                .ok_or_else(|| param_error("time out of range".to_string()))?;
            Ok(Value::Time(ns))
        }
        1186 => {
            if bytes.len() != 16 {
                return Err(param_error("invalid binary interval length".to_string()));
            }
            let time_us = i64::from_be_bytes(bytes[0..8].try_into().expect("8 bytes"));
            let days = i32::from_be_bytes(bytes[8..12].try_into().expect("4 bytes"));
            let months = i32::from_be_bytes(bytes[12..16].try_into().expect("4 bytes"));
            let ns = time_us
                .checked_mul(1_000)
                .ok_or_else(|| param_error("interval out of range".to_string()))?;
            Ok(Value::Interval(crate::sql::tz::PgInterval {
                months: i64::from(months),
                days: i64::from(days),
                ns,
            }))
        }
        1082 => {
            if bytes.len() != 4 {
                return Err(param_error("invalid binary date length".to_string()));
            }
            let mut arr = [0u8; 4];
            arr.copy_from_slice(bytes);
            let ns = crate::sql::value::pg_days_to_date_ns(i32::from_be_bytes(arr))
                .map_err(|e| param_error(e.to_string()))?;
            Ok(Value::Date(ns))
        }
        1700 => Ok(Value::Numeric(
            crate::Decimal::from_pg_binary(bytes).map_err(|e| param_error(e.to_string()))?,
        )),
        2950 => Ok(Value::Uuid(
            crate::uuid::Uuid::from_binary(bytes)
                .and_then(|u| u.checked())
                .map_err(|e| uuid_param_error(e, false))?,
        )),
        _ => {
            let text = String::from_utf8(bytes.to_vec())
                .map_err(|_| param_error("invalid UTF-8 in text parameter".to_string()))?;
            Ok(if oid == 0 || oid == 705 {
                infer_text_value(&text)
            } else {
                Value::Text(text)
            })
        }
    }
}

pub(super) fn decode_text(oid: Option<u32>, text: &str) -> Result<Value, ErrorInfo> {
    // PostgreSQL classifies malformed parameter text by target type:
    // datetime-family types get 22007 (invalid_datetime_format), every
    // other type 22P02 (invalid_text_representation). A generic
    // `param_error` (22023) is reserved for parameter *shape* problems
    // such as a bad binary length, not for malformed input text.
    let bad = |what: &str| {
        let code = if matches!(what, "date" | "timestamp" | "time" | "interval") {
            "22007"
        } else {
            "22P02"
        };
        err_info(
            code,
            format!("invalid input syntax for type {what}: {text:?}"),
        )
    };
    Ok(match oid {
        Some(16) => match text.to_ascii_lowercase().as_str() {
            "t" | "true" | "yes" | "on" | "1" => Value::Bool(true),
            "f" | "false" | "no" | "off" | "0" => Value::Bool(false),
            _ => return Err(bad("boolean")),
        },
        Some(21) => {
            let n: i64 = text.trim().parse().map_err(|_| bad("smallint"))?;
            Value::Long(i64::from(crate::types::checked_short(n).map_err(|_| {
                err_info("22003", "smallint out of range".to_string())
            })?))
        }
        Some(23) => {
            let n: i64 = text.trim().parse().map_err(|_| bad("integer"))?;
            Value::Long(i64::from(crate::types::checked_int(n).map_err(|_| {
                err_info("22003", "integer out of range".to_string())
            })?))
        }
        Some(20) | Some(26) => Value::Long(text.trim().parse::<i64>().map_err(|_| bad("integer"))?),
        Some(700) => Value::Float(f64::from(
            text.trim().parse::<f32>().map_err(|_| bad("real"))?,
        )),
        Some(701) => Value::Float(
            text.trim()
                .parse::<f64>()
                .map_err(|_| bad("double precision"))?,
        ),
        Some(1700) => Value::Numeric(
            crate::Decimal::parse(text.trim()).map_err(|e| err_info("22P02", e.to_string()))?,
        ),
        Some(2950) => Value::Uuid(
            crate::uuid::Uuid::parse(text.trim())
                .and_then(|u| u.checked())
                .map_err(|e| uuid_param_error(e, true))?,
        ),
        Some(1114) => Value::Timestamp(
            crate::sql::value::parse_timestamp_ns(text).map_err(|_| bad("timestamp"))?,
        ),
        Some(1184) => Value::TimestampTz(
            crate::sql::value::parse_timestamptz_ns(text, crate::sql::tz::current_zone())
                .map_err(|_| bad("timestamp"))?,
        ),
        Some(1083) => Value::Time(crate::sql::value::parse_time_ns(text).map_err(|_| bad("time"))?),
        Some(1186) => {
            Value::Interval(crate::sql::tz::parse_interval_full(text).ok_or_else(|| {
                // PostgreSQL 18.7: out-of-range interval field is
                // 22015, malformed interval input is 22007 (#548).
                if crate::sql::tz::interval_text_overflows(text) {
                    err_info(
                        "22015",
                        format!("interval field value out of range: {text:?}"),
                    )
                } else {
                    bad("interval")
                }
            })?)
        }
        Some(1082) => Value::Date(
            crate::sql::value::parse_date_ns(text).map_err(|e| err_info("22007", e.to_string()))?,
        ),
        Some(_) => Value::Text(text.to_string()),
        None => infer_text_value(text),
    })
}

pub(super) fn decode_params(
    portal: &Portal<PgStatement>,
) -> Result<(Vec<Value>, Vec<Option<u32>>), ErrorInfo> {
    let mut values = Vec::with_capacity(portal.parameters.len());
    let mut hints = Vec::with_capacity(portal.parameters.len());
    for (i, raw) in portal.parameters.iter().enumerate() {
        // Use the effective (possibly inferred) parameter types here too:
        // asyncpg sends no Parse types but its binary parameter bytes must be
        // decoded with the same OIDs reported in ParameterDescription.
        let hint_type = portal
            .statement
            .statement
            .param_types
            .get(i)
            .copied()
            .flatten()
            .or_else(|| {
                portal
                    .statement
                    .parameter_types
                    .get(i)
                    .cloned()
                    .flatten()
                    .map(|t| t.oid())
            });
        let oid = hint_type;
        hints.push(oid.filter(|o| *o != 0));
        let value = match raw {
            None => Value::Null,
            Some(bytes) => {
                if portal.parameter_format.is_binary(i) {
                    decode_binary(oid.unwrap_or(0), bytes.as_ref())?
                } else {
                    let text = std::str::from_utf8(bytes.as_ref())
                        .map_err(|_| param_error("invalid UTF-8 in text parameter".to_string()))?;
                    decode_text(oid, text)?
                }
            }
        };
        values.push(value);
    }
    Ok((values, hints))
}

// ---------------------------------------------------------------------------
// Statement type + query parser
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub(super) struct PgStatement {
    pub(super) sql: String,
    /// Type OIDs supplied by the client in Parse (usually empty for asyncpg).
    pub(super) param_oids: Vec<Option<u32>>,
    /// Effective parameter types used for both ParameterDescription and
    /// binary/text parameter decoding. Includes types inferred from casts
    /// and column comparisons when the client supplied no hints (N9).
    pub(super) param_types: Vec<Option<u32>>,
    /// Parameter count fixed at Parse time (with `param_types`), so
    /// Describe(Statement) does not need to re-prepare.
    pub(super) param_count: usize,
    /// DECLARE cursor recognised at Parse: (cursor name, inner query).
    /// Cached so Bind does not re-`classify` the SQL on every execution:
    /// per-Bind classify was pure per-execute overhead.
    pub(super) declare_cursor: Option<(String, String)>,
}

pub(super) struct PgQueryParser {
    pub(super) inner: Arc<ServerInner>,
}

pub(super) fn placeholder_scan_count(sql: &str) -> usize {
    let mut max_n = 0usize;
    let mut q_count = 0usize;
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'?' => {
                q_count += 1;
                i += 1;
            }
            b'$' => {
                let mut j = i + 1;
                let mut n: usize = 0;
                let mut any = false;
                while let Some(b) = bytes.get(j) {
                    if b.is_ascii_digit() {
                        any = true;
                        n = n.saturating_mul(10).saturating_add((*b - b'0') as usize);
                        j += 1;
                    } else {
                        break;
                    }
                }
                if any {
                    max_n = max_n.max(n);
                    i = j;
                } else {
                    i += 1;
                }
            }
            _ => i += 1,
        }
    }
    // Cap at MAX+1 as an "over the limit" sentinel (Finding 11):
    // the caller must error rather than allocate by an unbounded
    // wire-supplied count.
    let count = if q_count > 0 { q_count } else { max_n };
    count.min(crate::sql::pg_compat::MAX_PLACEHOLDER_PARAMS + 1)
}

#[async_trait]
impl QueryParser for PgQueryParser {
    type Statement = PgStatement;

    async fn parse_sql<C>(
        &self,
        _client: &C,
        sql: &str,
        types: &[Option<Type>],
    ) -> PgWireResult<Option<Self::Statement>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        if sql.len() > self.inner.config.max_message_bytes {
            return Err(PgWireError::UserError(Box::new(err_info(
                "54000",
                "prepared statement exceeds the maximum message size".to_string(),
            ))));
        }
        let param_oids: Vec<Option<u32>> = types
            .iter()
            .map(|t| t.as_ref().map(|ty| ty.oid()).filter(|o| *o != 0))
            .collect();
        // Session-level statements and engine-owned role/privilege DDL
        // are accepted without the sqlparser prepare pass (the engine's
        // role interceptor executes them); everything else must parse.
        // Keep the parsed statement: parameter inference below reuses
        // it instead of paying a second full sqlparser pass per Parse.
        // Classify once per Parse: this used to run three times here,
        // and the per-Bind DECLARE check re-classified again.
        let cmd = classify(sql);
        let mut parsed_stmt = None;
        if cmd == SessionCmd::Other && !crate::sql::roles::is_role_statement_sql(sql) {
            match self.inner.engine.parse_one(sql) {
                Ok((stmt, _)) => parsed_stmt = Some(stmt),
                Err(e) => return Err(PgWireError::UserError(Box::new(map_engine_error(&e)))),
            }
        }
        // Infer effective parameter types once at Parse time so binary
        // parameter decoding (which has no access to the engine) uses the
        // same types as the ParameterDescription sent to the client.
        // A DECLARE binds its parameters to the cursor query; infer their
        // effective types from that SELECT so binary parameters decode with
        // the same OIDs reported in ParameterDescription.
        //
        // Inference only (parse + placeholder count + cast/column
        // inference) — NOT a full prepare: `prepare_typed` substitutes
        // dummies and plans the statement (up to six modes), and doing
        // that at Parse made pipelined parameterized execution
        // (executemany, which never Describes) several times slower
        // than main. `Prepared.param_types` is exactly the inferred
        // hints, so ParameterDescription/binary decoding are
        // unaffected; Describe still prepares for the row schema.
        // Borrow the SQL text instead of cloning it per Parse (the clone
        // only existed to serve the Declare arm's owned query string).
        let effective: std::borrow::Cow<'_, str> = match &cmd {
            SessionCmd::Declare { query, .. } => std::borrow::Cow::Borrowed(query.as_str()),
            _ => std::borrow::Cow::Borrowed(sql),
        };
        let fallback = || {
            (
                placeholder_scan_count(&effective).max(param_oids.len()),
                param_oids.clone(),
            )
        };
        // No prescan result is cached here: every rewrite call site
        // recomputes `sql_may_need_rewrite` from the stored SQL text,
        // so an unconditional scan at Parse would be pure overhead
        // (parameter inference below always runs: typed
        // ParameterDescription is a correctness requirement for
        // asyncpg/pgjdbc binary encoding).
        let (param_count, param_types) = {
            match &cmd {
                // Role statements reach here with no parsed form (skipped
                // above) and DECLARE wraps an inner query: both keep the
                // sql-text inference path. A parsed Other statement infers
                // from the AST already in hand — no second parse.
                SessionCmd::Declare { .. } => self
                    .inner
                    .engine
                    .inferred_param_count_types(&effective, &param_oids)
                    .unwrap_or_else(fallback),
                SessionCmd::Other => match &parsed_stmt {
                    Some(stmt) => self
                        .inner
                        .engine
                        .inferred_param_count_types_parsed(stmt, &param_oids)
                        .unwrap_or_else(fallback),
                    None => self
                        .inner
                        .engine
                        .inferred_param_count_types(&effective, &param_oids)
                        .unwrap_or_else(fallback),
                },
                _ => (
                    placeholder_scan_count(&effective).max(param_oids.len()),
                    param_oids.clone(),
                ),
            }
        };
        let declare_cursor = match &cmd {
            SessionCmd::Declare { name, query, .. } => Some((name.clone(), query.clone())),
            _ => None,
        };
        Ok(Some(PgStatement {
            sql: sql.to_string(),
            param_oids,
            param_types,
            param_count,
            declare_cursor,
        }))
    }

    fn get_parameter_types(&self, stmt: &Self::Statement) -> PgWireResult<Vec<Type>> {
        // ParameterDescription is fixed at Parse time in PostgreSQL
        // (and in `do_parse` above): report the types inferred there
        // (explicit casts / column comparisons) instead of the raw
        // client hints, which would label every parameter OID 705
        // (unknown) and make asyncpg refuse temporal arguments.
        // No re-prepare here: that cost a full plan per Describe on
        // top of the Parse-time inference.
        let count = stmt.param_count;
        if count > crate::sql::pg_compat::MAX_PLACEHOLDER_PARAMS {
            return Err(PgWireError::UserError(Box::new(err_info(
                "54000",
                format!(
                    "statement requires {count} parameters, exceeding the maximum of {}",
                    crate::sql::pg_compat::MAX_PLACEHOLDER_PARAMS
                ),
            ))));
        }
        let mut out = Vec::with_capacity(count);
        for i in 0..count {
            let oid = stmt.param_types.get(i).copied().flatten();
            out.push(match oid {
                Some(o) => Type::from_oid(o).unwrap_or(Type::UNKNOWN),
                None => Type::UNKNOWN,
            });
        }
        Ok(out)
    }

    fn get_result_schema(
        &self,
        stmt: &Self::Statement,
        column_format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        let fmt0 = field_format(column_format, 0);
        match classify(&stmt.sql) {
            // DECLARE/FETCH/MOVE/CLOSE have no statement-level row
            // description (PostgreSQL sends NoData for DECLARE; the rows
            // come back on the FETCH simple query). Returning fields here
            // makes libpq see TUPLES_OK where psycopg expects COMMAND_OK.
            SessionCmd::Declare { .. }
            | SessionCmd::Fetch { .. }
            | SessionCmd::Move { .. }
            | SessionCmd::Close(_) => Ok(Vec::new()),
            SessionCmd::Show(name) => Ok(vec![FieldInfo::new(name, None, None, Type::TEXT, fmt0)]),
            SessionCmd::ShowAll => Ok(vec![
                FieldInfo::new("name".to_string(), None, None, Type::TEXT, fmt0),
                FieldInfo::new(
                    "setting".to_string(),
                    None,
                    None,
                    Type::TEXT,
                    field_format(column_format, 1),
                ),
                FieldInfo::new(
                    "description".to_string(),
                    None,
                    None,
                    Type::TEXT,
                    field_format(column_format, 2),
                ),
            ]),
            SessionCmd::Set(_)
            | SessionCmd::SetLocal(_)
            | SessionCmd::RoleSet(_)
            | SessionCmd::Reset(_)
            | SessionCmd::Begin
            | SessionCmd::LockTable { .. }
            | SessionCmd::Commit
            | SessionCmd::Rollback
            | SessionCmd::Savepoint(_)
            | SessionCmd::ReleaseSavepoint(_)
            | SessionCmd::RollbackToSavepoint(_)
            | SessionCmd::DiscardAll
            | SessionCmd::DiscardOther(_)
            | SessionCmd::Listen(_)
            | SessionCmd::Unlisten(_)
            | SessionCmd::Notify { .. }
            | SessionCmd::ListenBad(_)
            | SessionCmd::CopyIn(_)
            | SessionCmd::CopyOut(_)
            | SessionCmd::Deallocate(_) => Ok(Vec::new()),
            // Describe succeeds (NoData); the error surfaces at
            // Execute via handle_sql's CopyBad arm. Returning Err
            // here makes pgwire drop the connection.
            SessionCmd::CopyBad(..) => Ok(Vec::new()),
            SessionCmd::Unsupported(word) => Err(PgWireError::UserError(Box::new(err_info(
                "0A000",
                format!("{word} is not supported by esuyo-tsdb"),
            )))),
            SessionCmd::Other => {
                // Role/privilege/owner DDL is executed by the engine's
                // role interceptor, not the planner: Describe reports
                // NoData columns instead of failing in prepare_typed.
                if crate::sql::roles::is_role_statement_sql(&stmt.sql) {
                    return Ok(Vec::new());
                }
                // Pass the Parse-time inferred types, not the raw client
                // hints: re-inferring here re-gathers every table schema
                // on each Describe(portal) (per execution in a
                // parameterized loop). When no inference was recorded
                // (empty vec), prepare_typed infers as before.
                let hint_source: &[Option<u32>] = if stmt.param_types.is_empty() {
                    &stmt.param_oids
                } else {
                    &stmt.param_types
                };
                let prepared = self
                    .inner
                    .engine
                    .prepare_typed(&stmt.sql, hint_source)
                    .map_err(|e| PgWireError::UserError(Box::new(map_engine_error(&e))))?;
                Ok(prepared
                    .result_columns
                    .iter()
                    .enumerate()
                    .map(|(i, col)| {
                        // D7: a catalog view column carries its real PG
                        // type OID via the view definition; Describe must
                        // report that OID rather than the engine's storage
                        // type. Honour binary for OIDs with a real encoder.
                        if let Some(oid) =
                            crate::sql::pg_catalog_schema::wire_oid_for_column(&col.name, col.ty)
                        {
                            let pg_ty = Type::from_oid(oid).unwrap_or(Type::TEXT);
                            return FieldInfo::new(
                                col.name.clone(),
                                None,
                                None,
                                pg_ty,
                                d7_field_format(oid, column_format, i),
                            )
                            .with_type_size(-1)
                            .with_type_modifier(-1);
                        }
                        FieldInfo::new(
                            col.name.clone(),
                            None,
                            None,
                            pg_type_of(col.ty),
                            field_format_for_type(col.ty, column_format, i),
                        )
                        .with_type_size(pg_type_size(col.ty))
                        .with_type_modifier(match col.ty {
                            SqlType::Numeric(tm) => tm,
                            _ => -1,
                        })
                    })
                    .collect())
            }
        }
    }
}

/// Effective statement timeout for one statement: a session
/// `SET statement_timeout` (including `0` = disabled) overrides the
/// server `--statement-timeout-ms` default.
pub(super) fn resolve_statement_timeout(
    inner: &ServerInner,
    session: &Arc<std::sync::Mutex<SessionState>>,
) -> u64 {
    let (raw, sid) = {
        let guard = lock_session(session);
        (
            guard.params.get("statement_timeout").cloned(),
            guard.seq_session_id,
        )
    };
    // A `set_config('statement_timeout', ...)` lands in the session
    // GUC store (#176), not `params`; the store wins when present.
    let raw = inner
        .engine
        .session_guc_get(sid, "statement_timeout")
        .or(raw);
    // Round 2 (F1): every entry path (SET/SET LOCAL, set_config,
    // ALTER ROLE, startup packet) validates and canonicalises the
    // value with the shared PG grammar, so an unparseable stored
    // value is unreachable post-validation; `None` here means "no
    // session value" (server default) or a legacy pre-validation
    // stored value.
    match raw
        .as_deref()
        .and_then(crate::sql::session_guc::timeout_ms_value)
    {
        Some(ms) => ms,
        None => inner.config.statement_timeout_ms,
    }
}

pub(super) fn resolve_timestamp_precision(
    inner: &ServerInner,
    session: &Arc<std::sync::Mutex<SessionState>>,
) -> usize {
    // Round 2: consult the session GUC store first (like the
    // memory resolvers) so resolver-side role-limit resolution on
    // FLOOR switches takes effect without params surgery.
    let (raw, sid) = {
        let guard = lock_session(session);
        (
            guard.params.get("esuyo_timestamp_precision").cloned(),
            guard.seq_session_id,
        )
    };
    let raw = inner
        .engine
        .session_guc_get(sid, "esuyo_timestamp_precision")
        .or(raw);
    match raw.as_deref() {
        Some("9") => 9,
        _ => 6,
    }
}

/// Effective per-statement materialisation budget: a session
/// `SET esuyo_query_memory_limit` overrides the server default,
/// clamped to the operator ceiling for non-superuser sessions.
pub(super) fn resolve_query_memory_limit(
    inner: &ServerInner,
    session: &Arc<std::sync::Mutex<SessionState>>,
) -> u64 {
    let (raw, sid) = {
        let guard = lock_session(session);
        (
            guard.params.get("esuyo_query_memory_limit").cloned(),
            guard.seq_session_id,
        )
    };
    // `set_config(...)` writes land in the session GUC store (#176).
    let raw = inner
        .engine
        .session_guc_get(sid, "esuyo_query_memory_limit")
        .or(raw);
    let operator = inner.config.query_memory_limit_bytes;
    match raw.as_deref().and_then(crate::sql::mem_budget::parse_limit) {
        Some(v)
            if operator > 0
                && (v == 0 || v > operator)
                && !inner.engine.session_is_superuser(sid) =>
        {
            operator
        }
        Some(v) => v,
        None => operator,
    }
}

/// Effective per-query result memory budget: a session
/// `SET esuyo_result_memory_limit` overrides the server default,
/// clamped to the operator ceiling for non-superuser sessions.
pub(super) fn resolve_result_memory_limit(
    inner: &ServerInner,
    session: &Arc<std::sync::Mutex<SessionState>>,
) -> u64 {
    let (raw, sid) = {
        let guard = lock_session(session);
        (
            guard.params.get("esuyo_result_memory_limit").cloned(),
            guard.seq_session_id,
        )
    };
    // `set_config(...)` writes land in the session GUC store (#176).
    let raw = inner
        .engine
        .session_guc_get(sid, "esuyo_result_memory_limit")
        .or(raw);
    let operator = inner.config.result_memory_limit_bytes;
    match raw.as_deref().and_then(parse_result_memory_limit_value) {
        Some(v)
            if operator > 0
                && (v == 0 || v > operator)
                && !inner.engine.session_is_superuser(sid) =>
        {
            operator
        }
        Some(v) => v,
        None => operator,
    }
}
