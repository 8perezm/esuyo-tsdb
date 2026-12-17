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

/// A (possibly multi-dimensional) PostgreSQL array value: leaves are
/// element texts (`None` for a NULL element), lists nest by dimension.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Node {
    Leaf(Option<String>),
    List(Vec<Node>),
}

fn parse_node(bytes: &[u8], pos: &mut usize) -> Option<Node> {
    skip_ws(bytes, pos);
    match *bytes.get(*pos)? {
        b'{' => {
            *pos += 1;
            skip_ws(bytes, pos);
            if bytes.get(*pos) == Some(&b'}') {
                *pos += 1;
                return Some(Node::List(Vec::new()));
            }
            let mut items = Vec::new();
            loop {
                items.push(parse_node(bytes, pos)?);
                skip_ws(bytes, pos);
                match bytes.get(*pos) {
                    Some(b',') => {
                        *pos += 1;
                    }
                    Some(b'}') => {
                        *pos += 1;
                        break;
                    }
                    _ => return None,
                }
            }
            Some(Node::List(items))
        }
        b'"' => {
            *pos += 1;
            let mut s = String::new();
            let mut closed = false;
            while *pos < bytes.len() {
                let b = bytes[*pos];
                *pos += 1;
                if b == b'"' {
                    closed = true;
                    break;
                }
                if b == b'\\' && *pos < bytes.len() {
                    // Backslash escapes the next char (multi-byte aware).
                    let ch = utf8_char(bytes, *pos)?;
                    s.push(ch);
                    *pos += ch.len_utf8();
                } else {
                    let ch = utf8_char(bytes, *pos - 1)?;
                    s.push(ch);
                    *pos = *pos - 1 + ch.len_utf8();
                }
            }
            if closed {
                Some(Node::Leaf(Some(s)))
            } else {
                None
            }
        }
        _ => {
            let start = *pos;
            while *pos < bytes.len() && bytes[*pos] != b',' && bytes[*pos] != b'}' {
                *pos += 1;
            }
            let raw = std::str::from_utf8(&bytes[start..*pos]).ok()?.trim();
            if raw.is_empty() {
                return None;
            }
            if raw.eq_ignore_ascii_case("null") {
                Some(Node::Leaf(None))
            } else {
                Some(Node::Leaf(Some(raw.to_string())))
            }
        }
    }
}

/// Parse a PostgreSQL array literal of any dimension. `None` means
/// malformed input (including bare text without braces, which
/// PostgreSQL rejects as an array literal).
pub(crate) fn parse_nested(text: &str) -> Option<Node> {
    let t = text.trim();
    if !t.starts_with('{') {
        return None;
    }
    let bytes = t.as_bytes();
    let mut pos = 0usize;
    let node = parse_node(bytes, &mut pos)?;
    skip_ws(bytes, &mut pos);
    if pos != bytes.len() {
        return None;
    }
    Some(node)
}

fn format_leaf(element: &Option<String>, out: &mut String) {
    match element {
        None => out.push_str("NULL"),
        Some(s) => {
            let needs_quote = s.is_empty()
                || s.eq_ignore_ascii_case("null")
                || s.chars()
                    .any(|c| matches!(c, ',' | '{' | '}' | '"' | '\\') || c.is_ascii_whitespace());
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

/// Format a (possibly multi-dimensional) array value as PostgreSQL
/// array-literal text.
pub(crate) fn format_nested(node: &Node) -> String {
    let mut out = String::new();
    format_node_into(node, &mut out);
    out
}

fn format_node_into(node: &Node, out: &mut String) {
    match node {
        Node::Leaf(e) => format_leaf(e, out),
        Node::List(items) => {
            out.push('{');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                format_node_into(item, out);
            }
            out.push('}');
        }
    }
}

/// Shape of a rectangular array (`[3]`, `[2, 2]`, ...); `None` for a
/// ragged (non-rectangular) value, which PostgreSQL does not allow.
pub(crate) fn uniform_shape(node: &Node) -> Option<Vec<usize>> {
    match node {
        Node::Leaf(_) => Some(Vec::new()),
        Node::List(items) => {
            if items.is_empty() {
                return Some(vec![0]);
            }
            let first = uniform_shape(&items[0])?;
            if items
                .iter()
                .all(|c| uniform_shape(c).as_ref() == Some(&first))
            {
                let mut shape = vec![items.len()];
                shape.extend(first);
                Some(shape)
            } else {
                None
            }
        }
    }
}

/// Total number of leaf elements (`cardinality`).
pub(crate) fn leaf_count(node: &Node) -> usize {
    match node {
        Node::Leaf(_) => 1,
        Node::List(items) => items.iter().map(leaf_count).sum(),
    }
}

/// Leaf elements in row-major order (flattening).
pub(crate) fn leaves(node: &Node) -> Vec<Option<String>> {
    match node {
        Node::Leaf(e) => vec![e.clone()],
        Node::List(items) => items.iter().flat_map(leaves).collect(),
    }
}

/// PostgreSQL `array_cat` concatenation: equal shapes concatenate
/// along the first dimension; a one-dimension-lower operand is
/// grafted as a single slice when its shape matches the trailing
/// dimensions; an empty operand is the identity. `None` for
/// incompatible arrays (PG error 2202E).
pub(crate) fn cat(a: Node, b: Node) -> Option<Node> {
    let is_empty = |n: &Node| matches!(n, Node::List(v) if v.is_empty());
    if is_empty(&a) {
        return Some(b);
    }
    if is_empty(&b) {
        return Some(a);
    }
    let (Node::List(av), Node::List(bv)) = (&a, &b) else {
        return None;
    };
    let sa = uniform_shape(&a)?;
    let sb = uniform_shape(&b)?;
    if sa.len() == sb.len() && sa[1..] == sb[1..] {
        let mut out = av.clone();
        out.extend(bv.clone());
        return Some(Node::List(out));
    }
    if sa.len() + 1 == sb.len() && sa.as_slice() == &sb[1..] {
        let mut out = vec![a.clone()];
        out.extend(bv.clone());
        return Some(Node::List(out));
    }
    if sb.len() + 1 == sa.len() && sb.as_slice() == &sa[1..] {
        let mut out = av.clone();
        out.push(b);
        return Some(Node::List(out));
    }
    None
}

/// Validate a (possibly multi-dimensional) array text, returning a
/// clear error for malformed literals instead of guessing a value.
pub(crate) fn require_nested(text: &str, func: &str) -> Result<Node> {
    parse_nested(text).ok_or_else(|| {
        crate::error::Error::TypeError(format!(
            "{func} requires a valid array literal, got {text:?}"
        ))
    })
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
