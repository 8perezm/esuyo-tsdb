//! JSON values, PostgreSQL-compatible text rendering, and path extraction.
//!
//! This engine has no `json`/`jsonb` *column* storage type. JSON results are
//! carried as ordinary [`Value::Text`]/[`ResultColumn::Text`] cells holding the
//! PostgreSQL **text-format** representation, while the *declared* result type
//! ([`SqlType::Json`] / [`SqlType::Jsonb`]) carries the wire OID (114 / 3802)
//! so PostgreSQL drivers decode the cell as JSON. Nothing is silently tagged
//! as `text` when the query asked for `json`.
//!
//! Formatting follows PostgreSQL exactly where it is observable:
//! * `json` preserves key order and the `"key" : value` spacing emitted by
//!   `json_build_object` / `json_object_agg` (`{ "k" : v }`);
//! * `jsonb` sorts object keys by (length, bytes), drops duplicate keys
//!   (last wins) and emits `"key": value` with no space before the colon;
//! * control characters in strings use `\\b`, `\\f`, `\\n`, `\\r`, `\\t` and
//!   `\\u00xx`, other non-ASCII is emitted as raw UTF-8;
//! * non-finite floats/numerics become JSON *strings* `"NaN"`, `"Infinity"`,
//!   `"-Infinity"` (PostgreSQL 15+ behaviour), never invalid JSON numbers;
//! * `NULL` input becomes the JSON `null` literal, but an aggregate over an
//!   empty group returns SQL NULL (handled by the aggregate state).

use crate::decimal::Decimal;
use crate::error::{Error, Result};

use super::value::{
    format_date_ns, format_float, format_time_iso, format_timestamp_iso, format_timestamptz_iso,
    SqlType, Value,
};

/// Maximum nesting depth accepted by the JSON parser. Bounded so a hostile
/// document cannot overflow the stack; anything deeper is a parse error.
const MAX_DEPTH: usize = 100;

/// A parsed JSON value. Numbers keep their original text so `jsonb` preserves
/// numeric scale exactly as PostgreSQL does.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum JVal {
    Null,
    Bool(bool),
    /// Raw JSON number token.
    Number(String),
    String(String),
    Array(Vec<JVal>),
    /// Object members in insertion order. `jsonb` canonicalisation sorts them.
    Object(Vec<(String, JVal)>),
}

impl JVal {
    /// Render as a PostgreSQL `json` text fragment (no canonicalisation).
    pub(crate) fn to_json_text(&self) -> String {
        let mut out = String::new();
        self.write(&mut out, JsonStyle::Json);
        out
    }

    /// Render as a PostgreSQL `jsonb` text fragment (canonical form).
    pub(crate) fn to_jsonb_text(&self) -> String {
        let mut out = String::new();
        self.write(&mut out, JsonStyle::Jsonb);
        out
    }

    fn write(&self, out: &mut String, style: JsonStyle) {
        match self {
            JVal::Null => out.push_str("null"),
            JVal::Bool(true) => out.push_str("true"),
            JVal::Bool(false) => out.push_str("false"),
            JVal::Number(n) => {
                if style == JsonStyle::Jsonb {
                    out.push_str(&canonicalize_jsonb_number(n));
                } else {
                    out.push_str(n);
                }
            }
            JVal::String(s) => escape_json_string(s, out),
            JVal::Array(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    item.write(out, style);
                }
                out.push(']');
            }
            JVal::Object(members) => {
                let mut ordered: Vec<&(String, JVal)> = members.iter().collect();
                if style == JsonStyle::Jsonb {
                    // PostgreSQL sorts jsonb keys by length, then bytewise.
                    // Duplicate keys are kept once (last value wins), also
                    // handled here so both styles are safe.
                    ordered.sort_by(|a, b| {
                        a.0.len()
                            .cmp(&b.0.len())
                            .then_with(|| a.0.as_bytes().cmp(b.0.as_bytes()))
                    });
                    ordered.dedup_by(|a, b| a.0 == b.0);
                }
                match style {
                    JsonStyle::Json => out.push('{'),
                    JsonStyle::Jsonb => out.push('{'),
                }
                for (i, (key, value)) in ordered.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    escape_json_string(key, out);
                    match style {
                        // json_build_object / json_object_agg put a space on
                        // BOTH sides of the colon; jsonb only after it.
                        JsonStyle::Json => out.push_str(" : "),
                        JsonStyle::Jsonb => out.push_str(": "),
                    }
                    value.write(out, style);
                }
                match style {
                    JsonStyle::Json => out.push('}'),
                    JsonStyle::Jsonb => out.push('}'),
                }
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum JsonStyle {
    Json,
    Jsonb,
}

/// Append a string as a JSON string literal with PostgreSQL escaping.
pub(crate) fn escape_json_string(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write as _;
                // PostgreSQL emits control characters as lower-case hex.
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Parse a JSON document from text, returning an error for malformed input.
pub(crate) fn parse_json(text: &str) -> Result<JVal> {
    let bytes = text.as_bytes();
    let mut pos = 0usize;
    skip_ws(bytes, &mut pos);
    let value = parse_value(bytes, &mut pos, 0)?;
    skip_ws(bytes, &mut pos);
    if pos != bytes.len() {
        return Err(invalid_json("trailing characters after JSON value"));
    }
    Ok(value)
}

fn invalid_json(why: &str) -> Error {
    // `map_engine_error` recognises this prefix and reports 22P02
    // (invalid_text_representation), matching PostgreSQL's `json` input.
    Error::TypeError(format!("invalid input syntax for type json: {why}"))
}

fn skip_ws(bytes: &[u8], pos: &mut usize) {
    while *pos < bytes.len() && matches!(bytes[*pos], b' ' | b'\t' | b'\n' | b'\r') {
        *pos += 1;
    }
}

fn parse_value(bytes: &[u8], pos: &mut usize, depth: usize) -> Result<JVal> {
    if depth > MAX_DEPTH {
        return Err(invalid_json("maximum nesting depth exceeded"));
    }
    skip_ws(bytes, pos);
    let Some(&b) = bytes.get(*pos) else {
        return Err(invalid_json("unexpected end of input"));
    };
    match b {
        b'{' => parse_object(bytes, pos, depth),
        b'[' => parse_array(bytes, pos, depth),
        b'"' => Ok(JVal::String(parse_string(bytes, pos)?)),
        b't' => {
            expect_literal(bytes, pos, b"true")?;
            Ok(JVal::Bool(true))
        }
        b'f' => {
            expect_literal(bytes, pos, b"false")?;
            Ok(JVal::Bool(false))
        }
        b'n' => {
            expect_literal(bytes, pos, b"null")?;
            Ok(JVal::Null)
        }
        b'-' | b'0'..=b'9' => parse_number(bytes, pos),
        _ => Err(invalid_json("expected a JSON value")),
    }
}

fn expect_literal(bytes: &[u8], pos: &mut usize, lit: &[u8]) -> Result<()> {
    if bytes.get(*pos..*pos + lit.len()) == Some(lit) {
        *pos += lit.len();
        Ok(())
    } else {
        Err(invalid_json("invalid literal"))
    }
}

fn parse_string(bytes: &[u8], pos: &mut usize) -> Result<String> {
    if bytes.get(*pos) != Some(&b'"') {
        return Err(invalid_json("expected string"));
    }
    *pos += 1;
    let mut out = String::new();
    while *pos < bytes.len() {
        let b = bytes[*pos];
        *pos += 1;
        match b {
            b'"' => return Ok(out),
            b'\\' => {
                let Some(&e) = bytes.get(*pos) else {
                    return Err(invalid_json("unterminated escape"));
                };
                *pos += 1;
                match e {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'b' => out.push('\u{08}'),
                    b'f' => out.push('\u{0c}'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'u' => {
                        if *pos + 4 > bytes.len() {
                            return Err(invalid_json("short unicode escape"));
                        }
                        let hex = std::str::from_utf8(&bytes[*pos..*pos + 4])
                            .map_err(|_| invalid_json("bad unicode escape"))?;
                        let cp = u16::from_str_radix(hex, 16)
                            .map_err(|_| invalid_json("bad unicode escape"))?;
                        *pos += 4;
                        // Handle surrogate pairs.
                        let ch = if (0xd800..=0xdbff).contains(&cp) {
                            if bytes.get(*pos..*pos + 2) != Some(b"\\u") {
                                return Err(invalid_json("unpaired surrogate"));
                            }
                            *pos += 2;
                            if *pos + 4 > bytes.len() {
                                return Err(invalid_json("short surrogate escape"));
                            }
                            let hex2 = std::str::from_utf8(&bytes[*pos..*pos + 4])
                                .map_err(|_| invalid_json("bad surrogate escape"))?;
                            let low = u16::from_str_radix(hex2, 16)
                                .map_err(|_| invalid_json("bad surrogate escape"))?;
                            *pos += 4;
                            if !(0xdc00..=0xdfff).contains(&low) {
                                return Err(invalid_json("unpaired surrogate"));
                            }
                            let combined =
                                0x10000 + (((cp as u32) - 0xd800) << 10) + ((low as u32) - 0xdc00);
                            char::from_u32(combined)
                                .ok_or_else(|| invalid_json("bad surrogate pair"))?
                        } else {
                            char::from_u32(cp as u32)
                                .ok_or_else(|| invalid_json("bad unicode escape"))?
                        };
                        out.push(ch);
                    }
                    _ => return Err(invalid_json("invalid escape")),
                }
            }
            b if b < 0x20 => return Err(invalid_json("unescaped control character")),
            _ => {
                // Multi-byte UTF-8: copy the whole scalar.
                let start = *pos - 1;
                let ch = text_char_at(bytes, start)?;
                out.push(ch);
                *pos = start + ch.len_utf8();
            }
        }
    }
    Err(invalid_json("unterminated string"))
}

fn text_char_at(bytes: &[u8], start: usize) -> Result<char> {
    let rest = &bytes[start..];
    let len = utf8_char_len(rest[0]).ok_or_else(|| invalid_json("invalid UTF-8"))?;
    if len > rest.len() {
        return Err(invalid_json("invalid UTF-8"));
    }
    std::str::from_utf8(&rest[..len])
        .map_err(|_| invalid_json("invalid UTF-8"))?
        .chars()
        .next()
        .ok_or_else(|| invalid_json("invalid UTF-8"))
}

fn utf8_char_len(first: u8) -> Option<usize> {
    match first {
        0x00..=0x7f => Some(1),
        0xc0..=0xdf => Some(2),
        0xe0..=0xef => Some(3),
        0xf0..=0xf7 => Some(4),
        _ => None,
    }
}

fn parse_number(bytes: &[u8], pos: &mut usize) -> Result<JVal> {
    let start = *pos;
    if bytes.get(*pos) == Some(&b'-') {
        *pos += 1;
    }
    let mut any = false;
    while matches!(bytes.get(*pos), Some(b'0'..=b'9')) {
        *pos += 1;
        any = true;
    }
    if !any {
        return Err(invalid_json("invalid number"));
    }
    if bytes.get(*pos) == Some(&b'.') {
        *pos += 1;
        let mut frac = false;
        while matches!(bytes.get(*pos), Some(b'0'..=b'9')) {
            *pos += 1;
            frac = true;
        }
        if !frac {
            return Err(invalid_json("invalid number"));
        }
    }
    if matches!(bytes.get(*pos), Some(b'e') | Some(b'E')) {
        *pos += 1;
        if matches!(bytes.get(*pos), Some(b'+') | Some(b'-')) {
            *pos += 1;
        }
        let exp_start = *pos;
        let mut exp = false;
        while matches!(bytes.get(*pos), Some(b'0'..=b'9')) {
            *pos += 1;
            exp = true;
        }
        if !exp {
            return Err(invalid_json("invalid number"));
        }
        // Bound the exponent so jsonb canonicalisation cannot allocate an
        // unbounded string of leading/trailing zeros; PostgreSQL numeric
        // also rejects out-of-range exponents.
        if *pos - exp_start > 4 {
            return Err(invalid_json("numeric exponent out of range"));
        }
    }
    let token =
        std::str::from_utf8(&bytes[start..*pos]).map_err(|_| invalid_json("invalid number"))?;
    Ok(JVal::Number(token.to_string()))
}

fn parse_array(bytes: &[u8], pos: &mut usize, depth: usize) -> Result<JVal> {
    *pos += 1; // '['
    let mut items = Vec::new();
    skip_ws(bytes, pos);
    if bytes.get(*pos) == Some(&b']') {
        *pos += 1;
        return Ok(JVal::Array(items));
    }
    loop {
        items.push(parse_value(bytes, pos, depth + 1)?);
        skip_ws(bytes, pos);
        match bytes.get(*pos) {
            Some(b',') => {
                *pos += 1;
                skip_ws(bytes, pos);
                if bytes.get(*pos) == Some(&b']') {
                    return Err(invalid_json("trailing comma in array"));
                }
            }
            Some(b']') => {
                *pos += 1;
                return Ok(JVal::Array(items));
            }
            _ => return Err(invalid_json("expected ',' or ']' in array")),
        }
    }
}

fn parse_object(bytes: &[u8], pos: &mut usize, depth: usize) -> Result<JVal> {
    *pos += 1; // '{'
    let mut members: Vec<(String, JVal)> = Vec::new();
    skip_ws(bytes, pos);
    if bytes.get(*pos) == Some(&b'}') {
        *pos += 1;
        return Ok(JVal::Object(members));
    }
    loop {
        skip_ws(bytes, pos);
        let key = parse_string(bytes, pos)?;
        skip_ws(bytes, pos);
        if bytes.get(*pos) != Some(&b':') {
            return Err(invalid_json("expected ':' after object key"));
        }
        *pos += 1;
        let value = parse_value(bytes, pos, depth + 1)?;
        // Last duplicate key wins, like PostgreSQL jsonb.
        if let Some(existing) = members.iter_mut().find(|(k, _)| *k == key) {
            existing.1 = value;
        } else {
            members.push((key, value));
        }
        skip_ws(bytes, pos);
        match bytes.get(*pos) {
            Some(b',') => {
                *pos += 1;
                skip_ws(bytes, pos);
                if bytes.get(*pos) == Some(&b'}') {
                    return Err(invalid_json("trailing comma in object"));
                }
            }
            Some(b'}') => {
                *pos += 1;
                return Ok(JVal::Object(members));
            }
            _ => return Err(invalid_json("expected ',' or '}' in object")),
        }
    }
}

/// PostgreSQL-typed text rendering of a temporal value for JSON
/// embedding: DATE `YYYY-MM-DD`, TIME `HH:MM:SS[.frac]`, TIMESTAMPTZ
/// ISO with `T` and `±HH:MM` offset in the session zone, TIMESTAMP
/// ISO with `T`. Temporal values travel type-erased as
/// `Value::Timestamp`, so the planned type `ty` decides the form.
fn temporal_json_text(value: &Value, ty: SqlType) -> Option<String> {
    Some(match (value, ty) {
        (Value::Timestamp(ns), SqlType::Date) => format_date_ns(*ns),
        (Value::Timestamp(ns), SqlType::Time) => format_time_iso(*ns),
        (Value::Timestamp(ns), SqlType::TimestampTz) => {
            format_timestamptz_iso(*ns, super::tz::current_zone())
        }
        (Value::Timestamp(ns), _) => format_timestamp_iso(*ns),
        (Value::Date(ns), _) => format_date_ns(*ns),
        (Value::Time(ns), _) => format_time_iso(*ns),
        (Value::TimestampTz(ns), _) => format_timestamptz_iso(*ns, super::tz::current_zone()),
        _ => return None,
    })
}

/// Convert a SQL scalar to its PostgreSQL `to_json`/`to_jsonb` fragment.
/// `ty` is the value's planned SQL type (used for the temporal forms:
/// a DATE/DATE/TIME/TIMESTAMPTZ carried as `Value::Timestamp` renders
/// in its own PostgreSQL JSON shape). `text_kind` is true when the SQL
/// type carries a cast to `json` ([`SqlType::Json`]/[`SqlType::Jsonb`]):
/// such values are inserted verbatim (and canonicalised when `jsonb`)
/// instead of being quoted as strings.
pub(crate) fn sql_to_json(
    value: &Value,
    ty: SqlType,
    text_kind: bool,
    jsonb: bool,
) -> Result<String> {
    if value.is_null() {
        return Ok("null".to_string());
    }
    if text_kind {
        let text = match value {
            Value::Text(s) => s.as_str(),
            other => {
                let s = other.to_text().unwrap_or_default();
                return normalize_json_text(&s, jsonb);
            }
        };
        return normalize_json_text(text, jsonb);
    }
    Ok(match value {
        Value::Null => "null".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Long(v) => v.to_string(),
        Value::Float(f) => number_to_json(*f),
        Value::Numeric(d) => numeric_to_json(d),
        Value::Text(s) => {
            let mut out = String::new();
            escape_json_string(s, &mut out);
            out
        }
        Value::Timestamp(_)
        | Value::Date(_)
        | Value::Uuid(_)
        | Value::Time(_)
        | Value::TimestampTz(_)
        | Value::Interval(_) => {
            let s = temporal_json_text(value, ty)
                .unwrap_or_else(|| value.to_text().unwrap_or_default());
            let mut out = String::new();
            escape_json_string(&s, &mut out);
            out
        }
    })
}

fn number_to_json(f: f64) -> String {
    if f.is_finite() {
        float8out(f)
    } else {
        // Non-finite numbers are JSON strings ("NaN", "Infinity", "…").
        let s = format_float(f);
        let mut out = String::new();
        escape_json_string(&s, &mut out);
        out
    }
}

/// PostgreSQL `float8out` text form: decimal notation when the decimal
/// exponent is in `-4..=15`, scientific notation otherwise. The exponent
/// is always signed and at least two digits (`1e-05`, `1e+16`, `1e+308`),
/// matching PostgreSQL's `%g`-style output. Rust's `Display` never emits
/// exponent notation for `f64`, so it is the plain form in the decimal
/// range; `{:e}` gives the shortest round-trip mantissa and exponent for
/// the scientific range.
fn float8out(f: f64) -> String {
    if f == 0.0 {
        return if f.is_sign_negative() { "-0" } else { "0" }.to_string();
    }
    let sci = format!("{f:e}");
    let (mantissa, exponent) = sci
        .split_once('e')
        .expect("scientific float always has an exponent");
    let exp: i32 = exponent.parse().expect("valid float exponent");
    if (-4..=15).contains(&exp) {
        format!("{f}")
    } else {
        let sign = if exp < 0 { '-' } else { '+' };
        format!("{mantissa}e{sign}{:02}", exp.unsigned_abs())
    }
}

/// Canonicalise a jsonb number lexeme to PostgreSQL's `numeric` text
/// output. Exponent-form numbers become plain decimals (scale preserved);
/// tokens without an exponent are left verbatim, because PostgreSQL keeps
/// their scale (`1.0` stays `1.0`, `100.00` stays `100.00`).
fn canonicalize_jsonb_number(token: &str) -> String {
    let Some((significand, exponent)) = token
        .find(['e', 'E'])
        .map(|i| (&token[..i], &token[i + 1..]))
    else {
        return token.to_string();
    };
    let exp: i32 = exponent.parse().unwrap_or(0); // validated by the parser
    let negative = significand.starts_with('-');
    let unsigned = significand.trim_start_matches(['-', '+']);
    let (int_part, frac_part) = match unsigned.split_once('.') {
        Some((a, b)) => (a, b),
        None => (unsigned, ""),
    };
    // Drop leading zeros so `0.01e2` becomes `1`, not `001`.
    let digits = format!("{int_part}{frac_part}");
    let digits = digits.trim_start_matches('0');
    let digits = if digits.is_empty() { "0" } else { digits };
    let shift = exp - frac_part.len() as i32;
    let body = if shift >= 0 {
        format!("{digits}{}", "0".repeat(shift as usize))
    } else {
        let need = (-shift) as usize;
        if digits.len() > need {
            let point = digits.len() - need;
            format!("{}.{}", &digits[..point], &digits[point..])
        } else {
            format!("0.{}{}", "0".repeat(need - digits.len()), digits)
        }
    };
    if negative {
        format!("-{body}")
    } else {
        body
    }
}

fn numeric_to_json(d: &Decimal) -> String {
    if d.is_special() {
        let s = d.to_display_string();
        let mut out = String::new();
        escape_json_string(&s, &mut out);
        out
    } else {
        d.to_display_string()
    }
}

/// Parse and re-render a JSON text. `json` keeps its original bytes exactly
/// (PostgreSQL's `json` type is whitespace/order-preserving); `jsonb` returns
/// the canonical form.
pub(crate) fn normalize_json_text(text: &str, canonical: bool) -> Result<String> {
    if !canonical {
        // Validate, then return the original text unchanged: `json` preserves
        // input whitespace and key order byte for byte.
        parse_json(text)?;
        return Ok(text.to_string());
    }
    Ok(parse_json(text)?.to_jsonb_text())
}

/// A single path step for `->` / `json_extract_path`.
#[derive(Debug, Clone)]
pub(crate) enum PathStep {
    Key(String),
    Index(i64),
}

/// Extract a path from JSON text. Returns `None` for SQL NULL (a missing key
/// or out-of-range index yields JSON/SQL NULL, matching PostgreSQL).
pub(crate) fn extract_path<'a>(root: &'a JVal, path: &[PathStep]) -> Option<&'a JVal> {
    let mut current = root;
    for step in path {
        current = match (current, step) {
            (JVal::Object(members), PathStep::Key(key)) => {
                &members.iter().find(|(k, _)| k == key)?.1
            }
            // `json_extract_path(doc, 'a', '1')`: a textual path step that
            // names no object key is also accepted as an array index. This
            // makes the path functions useful on arrays without requiring
            // an integer literal.
            (JVal::Array(items), PathStep::Key(key)) => {
                let idx: i64 = key.parse().ok()?;
                let i = if idx < 0 {
                    items.len() as i64 + idx
                } else {
                    idx
                };
                if i < 0 {
                    return None;
                }
                items.get(i as usize)?
            }
            (JVal::Array(items), PathStep::Index(idx)) => {
                let i = if *idx < 0 {
                    items.len() as i64 + *idx
                } else {
                    *idx
                };
                if i < 0 {
                    return None;
                }
                items.get(i as usize)?
            }
            _ => return None,
        };
    }
    Some(current)
}

/// Parse `text` as JSON and extract `path`.
pub(crate) fn extract_from_text(text: &str, path: &[PathStep]) -> Result<Option<JVal>> {
    let root = parse_json(text)?;
    Ok(extract_path(&root, path).cloned())
}

/// PostgreSQL `?` existence: top-level object key (last duplicate
/// wins, matching jsonb storage), string array element, or — for a
/// scalar string document — equality with the string itself.
pub(crate) fn jsonb_exists_key(root: &JVal, key: &str) -> bool {
    match root {
        JVal::Object(members) => members.iter().rev().any(|(k, _)| k == key),
        JVal::Array(items) => items
            .iter()
            .any(|it| matches!(it, JVal::String(s) if s == key)),
        JVal::String(s) => s == key,
        _ => false,
    }
}

fn jsonb_scalar_equal(a: &JVal, b: &JVal) -> bool {
    match (a, b) {
        (JVal::Number(x), JVal::Number(y)) => match (Decimal::parse(x), Decimal::parse(y)) {
            (Ok(dx), Ok(dy)) => dx == dy,
            _ => x == y,
        },
        _ => a == b,
    }
}

/// PostgreSQL jsonb `@>` containment: objects by key subset
/// (recursively), arrays by "every RHS element is contained in some
/// LHS element", array-over-scalar by element containment, scalars by
/// (numeric-aware) equality.
pub(crate) fn jsonb_contains(a: &JVal, b: &JVal) -> bool {
    match (a, b) {
        (JVal::Object(am), JVal::Object(bm)) => bm.iter().all(|(k, bv)| {
            am.iter()
                .rev()
                .find(|(ak, _)| ak == k)
                .is_some_and(|(_, av)| jsonb_contains(av, bv))
        }),
        (JVal::Array(aa), JVal::Array(ba)) => ba
            .iter()
            .all(|be| aa.iter().any(|ae| jsonb_contains(ae, be))),
        (JVal::Array(aa), _) => aa.iter().any(|ae| jsonb_contains(ae, b)),
        (JVal::Object(_), _) => false,
        _ => jsonb_scalar_equal(a, b),
    }
}

/// Render the result of `->>` (text): strings are unquoted, everything else is
/// its JSON representation; JSON `null` maps to SQL NULL.
pub(crate) fn as_text(val: &JVal) -> Option<String> {
    match val {
        JVal::Null => None,
        JVal::String(s) => Some(s.clone()),
        other => Some(other.to_jsonb_text()),
    }
}
