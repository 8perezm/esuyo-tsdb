//! Minimal PostgreSQL array-literal text codec for the array functions.
//!
//! The engine has no array column type: values are carried as PostgreSQL
//! array-literal text (`{1,2,3}`, `{"a,b",NULL}`) with an array type OID on
//! the wire. These helpers parse and format that representation so the array
//! functions agree with what a PostgreSQL client sends and expects.

use crate::error::Result;

/// Parse a one-dimensional PostgreSQL array literal. Unquoted `NULL` is a
/// NULL element; quoted strings may contain commas, braces, quotes and
/// backslashes (escaped with a backslash). `None` means malformed input.
pub(crate) fn parse(text: &str) -> Option<Vec<Option<String>>> {
    let t = text.trim();
    if !t.starts_with('{') || !t.ends_with('}') {
        return None;
    }
    let inner = &t[1..t.len() - 1];
    if inner.trim().is_empty() {
        return Some(Vec::new());
    }
    let bytes = inner.as_bytes();
    let mut pos = 0usize;
    let mut out = Vec::new();
    loop {
        skip_ws(bytes, &mut pos);
        if pos < bytes.len() && bytes[pos] == b'"' {
            pos += 1;
            let mut s = String::new();
            while pos < bytes.len() {
                let b = bytes[pos];
                pos += 1;
                if b == b'"' {
                    break;
                }
                if b == b'\\' && pos < bytes.len() {
                    s.push(bytes[pos] as char);
                    pos += 1;
                } else {
                    let start = pos - 1;
                    let ch = utf8_char(bytes, start)?;
                    s.push(ch);
                    pos = start + ch.len_utf8();
                }
            }
            out.push(Some(s));
        } else {
            let start = pos;
            while pos < bytes.len() && bytes[pos] != b',' {
                pos += 1;
            }
            let raw = std::str::from_utf8(&bytes[start..pos]).ok()?.trim();
            if raw.eq_ignore_ascii_case("null") {
                out.push(None);
            } else {
                out.push(Some(raw.to_string()));
            }
        }
        skip_ws(bytes, &mut pos);
        if pos >= bytes.len() {
            return Some(out);
        }
        if bytes[pos] != b',' {
            return None;
        }
        pos += 1;
        if pos >= bytes.len() {
            return None; // trailing comma
        }
    }
}

fn skip_ws(b: &[u8], p: &mut usize) {
    while *p < b.len() && b[*p].is_ascii_whitespace() {
        *p += 1;
    }
}

fn utf8_char(b: &[u8], start: usize) -> Option<char> {
    let first = *b.get(start)?;
    let len = match first {
        0x00..=0x7f => 1,
        0xc0..=0xdf => 2,
        0xe0..=0xef => 3,
        0xf0..=0xf7 => 4,
        _ => return None,
    };
    std::str::from_utf8(b.get(start..start + len)?)
        .ok()?
        .chars()
        .next()
}

/// Format elements as a PostgreSQL array literal.
pub(crate) fn format(elements: &[Option<String>]) -> String {
    let mut out = String::from("{");
    for (i, element) in elements.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        match element {
            None => out.push_str("NULL"),
            Some(s) => {
                let needs_quote = s.is_empty()
                    || s.eq_ignore_ascii_case("null")
                    || s.chars().any(|c| {
                        matches!(c, ',' | '{' | '}' | '"' | '\\') || c.is_ascii_whitespace()
                    });
                if needs_quote {
                    out.push('"');
                    for c in s.chars() {
                        if c == '"' || c == '\\' {
                            out.push('\\');
                        }
                        out.push(c);
                    }
                    out.push('"');
                } else {
                    out.push_str(s);
                }
            }
        }
    }
    out.push('}');
    out
}

/// `array_to_string(array, delimiter[, null_string])`.
pub(crate) fn array_to_string(
    text: &str,
    delim: &str,
    null_string: Option<&str>,
) -> Option<String> {
    let elements = parse(text)?;
    let parts: Vec<String> = elements
        .iter()
        .map(|e| match e {
            Some(s) => s.clone(),
            None => null_string.unwrap_or_default().to_string(),
        })
        .collect();
    Some(parts.join(delim))
}

/// `string_to_array(text, delimiter[, null_string])`.
pub(crate) fn string_to_array(
    text: &str,
    delim: &str,
    null_string: Option<&str>,
) -> Vec<Option<String>> {
    if delim.is_empty() {
        return text.chars().map(|c| Some(c.to_string())).collect();
    }
    text.split(delim)
        .map(|part| match null_string {
            Some(n) if part == n => None,
            _ => Some(part.to_string()),
        })
        .collect()
}

/// Validate a one-dimensional array text, returning a clear error for
/// malformed literals instead of guessing a value.
pub(crate) fn require_array(text: &str, func: &str) -> Result<Vec<Option<String>>> {
    parse(text).ok_or_else(|| {
        crate::error::Error::TypeError(format!(
            "{func} requires a valid array literal, got {text:?}"
        ))
    })
}
