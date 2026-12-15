//! Report-style scalar functions with PostgreSQL semantics that do not
//! yet live in `expr.rs`/`scalar_extra.rs`: `to_hex`, `md5`, `translate`,
//! `overlay`, `similar_to` and `LIKE ... ESCAPE`.
//!
//! Kept in one module so the shared dispatchers only need a couple of
//! match arms. All functions here are strict (NULL in => NULL out).

use crate::error::{Error, Result};

use super::catalog::SymSnapshot;
use super::expr::{scalar_text_cow, ScalarRef};
use super::value::Value;

fn text_arg<'a>(s: ScalarRef<'a>, dict: &'a SymSnapshot) -> Option<String> {
    scalar_text_cow(s, dict).map(|c| c.into_owned())
}

fn int_arg(s: ScalarRef<'_>) -> Option<i64> {
    match s {
        ScalarRef::Long(v) => Some(v),
        ScalarRef::Float(f) if f.is_finite() && f.fract() == 0.0 => Some(f as i64),
        _ => None,
    }
}

/// `to_hex(n)`: lowercase hexadecimal of the 64-bit two's-complement
/// value (PostgreSQL prints `-1` as `ffffffffffffffff`).
pub fn to_hex(args: &[ScalarRef<'_>]) -> Result<Value> {
    let n = args.first().copied().unwrap_or(ScalarRef::Null);
    if n.is_null() {
        return Ok(Value::Null);
    }
    let v = int_arg(n).ok_or_else(|| Error::TypeError("to_hex requires an integer".into()))?;
    Ok(Value::Text(format!("{:x}", v as u64)))
}

// --- MD5 (RFC 1321), implemented locally so no optional crate feature is
// needed. Produces the same 32 lowercase hex digits as PostgreSQL md5().
const MD5_S: [u32; 64] = [
    7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9,
    14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10, 15,
    21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
];

fn md5_k(i: usize) -> u32 {
    // K[i] = floor(abs(sin(i+1)) * 2^32), precomputed constants.
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];
    K[i]
}

fn md5_digest(bytes: &[u8]) -> [u8; 16] {
    let bit_len = (bytes.len() as u64).wrapping_mul(8);
    let mut msg = bytes.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());

    let (mut a0, mut b0, mut c0, mut d0) =
        (0x67452301u32, 0xefcdab89u32, 0x98badcfeu32, 0x10325476u32);
    for chunk in msg.as_chunks::<64>().0 {
        let mut m = [0u32; 16];
        for (i, slot) in m.iter_mut().enumerate() {
            let j = i * 4;
            *slot = u32::from_le_bytes([chunk[j], chunk[j + 1], chunk[j + 2], chunk[j + 3]]);
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for (i, &rot) in MD5_S.iter().enumerate() {
            let (f, g) = if i < 16 {
                ((b & c) | (!b & d), i)
            } else if i < 32 {
                ((d & b) | (!d & c), (5 * i + 1) % 16)
            } else if i < 48 {
                (b ^ c ^ d, (3 * i + 5) % 16)
            } else {
                (c ^ (b | !d), (7 * i) % 16)
            };
            let f = f.wrapping_add(a).wrapping_add(md5_k(i)).wrapping_add(m[g]);
            a = d;
            d = c;
            c = b;
            b = b.wrapping_add(f.rotate_left(rot));
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }
    let mut out = [0u8; 16];
    out[0..4].copy_from_slice(&a0.to_le_bytes());
    out[4..8].copy_from_slice(&b0.to_le_bytes());
    out[8..12].copy_from_slice(&c0.to_le_bytes());
    out[12..16].copy_from_slice(&d0.to_le_bytes());
    out
}

pub fn md5(args: &[ScalarRef<'_>], dict: &SymSnapshot) -> Result<Value> {
    let s = args.first().copied().unwrap_or(ScalarRef::Null);
    if s.is_null() {
        return Ok(Value::Null);
    }
    let text = text_arg(s, dict).ok_or_else(|| Error::TypeError("md5 requires text".into()))?;
    let digest = md5_digest(text.as_bytes());
    Ok(Value::Text(
        digest.iter().map(|b| format!("{b:02x}")).collect(),
    ))
}

/// `translate(string, from, to)`: map each character of `from` to the
/// same-position character of `to`; extra `from` characters are removed
/// and extra `to` characters ignored. Duplicate `from` characters use
/// the first mapping (PostgreSQL behaviour).
pub fn translate(args: &[ScalarRef<'_>], dict: &SymSnapshot) -> Result<Value> {
    let (Some(s), Some(from), Some(to)) = (
        args.first().copied(),
        args.get(1).copied(),
        args.get(2).copied(),
    ) else {
        return Ok(Value::Null);
    };
    if s.is_null() || from.is_null() || to.is_null() {
        return Ok(Value::Null);
    }
    let s = text_arg(s, dict).ok_or_else(|| Error::TypeError("translate requires text".into()))?;
    let from = text_arg(from, dict)
        .ok_or_else(|| Error::TypeError("translate from must be text".into()))?;
    let to =
        text_arg(to, dict).ok_or_else(|| Error::TypeError("translate to must be text".into()))?;
    let mut map: std::collections::HashMap<char, Option<char>> = std::collections::HashMap::new();
    let fc: Vec<char> = from.chars().collect();
    let tc: Vec<char> = to.chars().collect();
    for (i, c) in fc.iter().enumerate() {
        map.entry(*c).or_insert(tc.get(i).copied());
    }
    Ok(Value::Text(
        s.chars()
            .flat_map(|c| match map.get(&c) {
                Some(Some(r)) => Some(*r),
                Some(None) => None,
                None => Some(c),
            })
            .collect(),
    ))
}

/// `overlay(text PLACING replacement FROM start [FOR count])`: 1-based
/// character positions, PostgreSQL semantics.
pub fn overlay(args: &[ScalarRef<'_>], dict: &SymSnapshot) -> Result<Value> {
    let (Some(s), Some(what), Some(from)) = (
        args.first().copied(),
        args.get(1).copied(),
        args.get(2).copied(),
    ) else {
        return Ok(Value::Null);
    };
    if s.is_null() || what.is_null() || from.is_null() {
        return Ok(Value::Null);
    }
    let s = text_arg(s, dict).ok_or_else(|| Error::TypeError("overlay requires text".into()))?;
    let what = text_arg(what, dict)
        .ok_or_else(|| Error::TypeError("overlay replacement must be text".into()))?;
    let start =
        int_arg(from).ok_or_else(|| Error::TypeError("overlay start must be an integer".into()))?;
    let count = match args.get(3).copied() {
        None | Some(ScalarRef::Null) => None,
        Some(v) => Some(
            int_arg(v)
                .ok_or_else(|| Error::TypeError("overlay count must be an integer".into()))?,
        ),
    };
    let chars: Vec<char> = s.chars().collect();
    let len = chars.len();
    // PostgreSQL appends when the start is past the end, but a start
    // below 1 is an error (overlay is defined via SUBSTRING(s FROM 1
    // FOR start-1), so a negative length is illegal). Never clamp it.
    if start < 1 {
        return Err(Error::TypeError(
            "overlay start must be at least 1 (negative substring length not allowed)".into(),
        ));
    }
    let start = start.min(len.saturating_add(1) as i64);
    let begin = (start - 1) as usize;
    let span = count.unwrap_or(what.chars().count() as i64).max(0) as usize;
    let end = (begin + span).min(len);
    let mut out: String = chars[..begin].iter().collect();
    out.push_str(&what);
    out.extend(chars[end..].iter());
    Ok(Value::Text(out))
}

/// Translate a SQL `SIMILAR TO` pattern into an anchored Rust regex.
/// `escape` is `Some('\\')` by default, the caller's `ESCAPE` character,
/// or `None` for `ESCAPE ''` (no escape mechanism at all). Only the chosen
/// escape character introduces a literal; in particular, with a non-`\`
/// escape a backslash is an ordinary character, and `!!` with ESCAPE '!'
/// is one literal `!` rather than an escaped backslash.
fn similar_regex(pattern: &str, escape: Option<char>) -> Result<String> {
    let mut out = String::from("^(");
    let mut chars = pattern.chars().peekable();
    while let Some(c) = chars.next() {
        if Some(c) == escape {
            let Some(n) = chars.next() else {
                return Err(Error::TypeError(
                    "SIMILAR TO pattern must not end with escape character".into(),
                ));
            };
            out.push_str(&regex::escape(&n.to_string()));
            continue;
        }
        match c {
            '%' => out.push_str(".*"),
            '_' => out.push('.'),
            // POSIX quantifiers/groups/classes are part of SIMILAR TO.
            '*' | '+' | '?' | '|' | '(' | ')' | '[' | ']' | '{' | '}' | '^' | '$' => out.push(c),
            other => out.push_str(&regex::escape(&other.to_string())),
        }
    }
    out.push_str(")$");
    Ok(out)
}

/// Parse an ESCAPE argument: `None` input means the default backslash;
/// an empty string means "no escape" (`ESCAPE ''`); anything longer than
/// one character is an error.
fn escape_char<'a>(
    arg: Option<ScalarRef<'a>>,
    dict: &'a SymSnapshot,
    what: &str,
) -> Result<Option<char>> {
    let Some(arg) = arg else {
        return Ok(Some('\\'));
    };
    if arg.is_null() {
        return Ok(None);
    }
    let text = text_arg(arg, dict)
        .ok_or_else(|| Error::TypeError(format!("{what} ESCAPE must be text")))?;
    let mut chars = text.chars();
    let first = chars.next();
    if chars.next().is_some() {
        return Err(Error::TypeError(format!(
            "{what} ESCAPE must be a single character"
        )));
    }
    Ok(first)
}

/// `SIMILAR TO`: SQL regex with `%`/`_` wildcards, anchored to the whole
/// string. `negated` implements `NOT SIMILAR TO`.
pub fn similar_to(args: &[ScalarRef<'_>], dict: &SymSnapshot, negated: bool) -> Result<Value> {
    let (Some(s), Some(pat)) = (args.first().copied(), args.get(1).copied()) else {
        return Ok(Value::Null);
    };
    if s.is_null() || pat.is_null() {
        return Ok(Value::Null);
    }
    let s = text_arg(s, dict).ok_or_else(|| Error::TypeError("SIMILAR TO requires text".into()))?;
    let pat = text_arg(pat, dict)
        .ok_or_else(|| Error::TypeError("SIMILAR TO pattern must be text".into()))?;
    let escape = escape_char(args.get(2).copied(), dict, "SIMILAR TO")?;
    let re = regex::RegexBuilder::new(&similar_regex(&pat, escape)?)
        .case_insensitive(false)
        .dot_matches_new_line(true)
        .build()
        .map_err(|e| Error::Unsupported(format!("SIMILAR TO pattern is invalid: {e}")))?;
    Ok(Value::Bool(re.is_match(&s) != negated))
}

/// `LIKE ... ESCAPE`: full LIKE matcher with a caller-chosen escape
/// character. `%` matches any run, `_` one character, and the escape
/// character makes the next character literal.
pub fn like_escape(
    args: &[ScalarRef<'_>],
    dict: &SymSnapshot,
    negated: bool,
    case_insensitive: bool,
) -> Result<Value> {
    let (Some(s), Some(pat), Some(esc)) = (
        args.first().copied(),
        args.get(1).copied(),
        args.get(2).copied(),
    ) else {
        return Ok(Value::Null);
    };
    if s.is_null() || pat.is_null() || esc.is_null() {
        return Ok(Value::Null);
    }
    let s = text_arg(s, dict).ok_or_else(|| Error::TypeError("LIKE requires text".into()))?;
    let pat =
        text_arg(pat, dict).ok_or_else(|| Error::TypeError("LIKE pattern must be text".into()))?;
    // PostgreSQL permits `ESCAPE ''`: an empty escape disables escaping
    // entirely, so `%` and `_` are always wildcards. A longer string is
    // still a type error.
    let escape = escape_char(Some(esc), dict, "LIKE")?;
    let value: String = if case_insensitive {
        s.to_lowercase()
    } else {
        s
    };
    let pattern: String = if case_insensitive {
        pat.to_lowercase()
    } else {
        pat
    };
    let v: Vec<char> = value.chars().collect();
    let p: Vec<char> = pattern.chars().collect();
    // Tokens: Literal(c) or AnyOne or AnyRun.
    enum Tok {
        Lit(char),
        One,
        Run,
    }
    let mut toks: Vec<Tok> = Vec::with_capacity(p.len());
    let mut i = 0usize;
    while i < p.len() {
        if escape == Some(p[i]) {
            i += 1;
            if i >= p.len() {
                return Err(Error::TypeError("LIKE ESCAPE at end of pattern".into()));
            }
            toks.push(Tok::Lit(p[i]));
        } else if p[i] == '%' {
            toks.push(Tok::Run);
        } else if p[i] == '_' {
            toks.push(Tok::One);
        } else {
            toks.push(Tok::Lit(p[i]));
        }
        i += 1;
    }
    // Classic wildcard DP over characters.
    let mut dp = vec![false; v.len() + 1];
    dp[0] = true;
    for t in &toks {
        let mut next = vec![false; v.len() + 1];
        match t {
            Tok::Run => {
                let mut seen = false;
                for j in 0..=v.len() {
                    seen |= dp[j];
                    next[j] = seen;
                }
            }
            Tok::One => {
                next[1..=v.len()].copy_from_slice(&dp[..v.len()]);
            }
            Tok::Lit(c) => {
                for j in 1..=v.len() {
                    next[j] = dp[j - 1] && v[j - 1] == *c;
                }
            }
        }
        dp = next;
    }
    Ok(Value::Bool(dp[v.len()] != negated))
}
