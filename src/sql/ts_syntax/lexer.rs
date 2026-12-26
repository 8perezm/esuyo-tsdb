// ---------------------------------------------------------------------------
// Lexer (total: never panics, never fails)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TokKind {
    Word,
    /// Integer/decimal literal with no following letters.
    Number,
    /// Digits immediately followed by letters, e.g. `500ms`, `1m`.
    Interval,
    Str,
    QIdent,
    Sym(u8),
    Other,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Tok {
    pub(super) kind: TokKind,
    pub(super) start: usize,
    pub(super) end: usize,
}

fn is_word_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

fn is_word_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

pub(super) fn lex(input: &str) -> Vec<Tok> {
    let bytes = input.as_bytes();
    let mut toks = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        // Whitespace.
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comment.
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment.
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            while i < bytes.len() && !(bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/')) {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        // String literal ('...' with '' escape).
        if b == b'\'' {
            let start = i;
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
            toks.push(Tok {
                kind: TokKind::Str,
                start,
                end: i,
            });
            continue;
        }
        // Dollar-quoted string ($tag$...$tag$): one opaque Str token,
        // so its body is never mistaken for SQL keywords/operators
        // (issue #275). A tag is empty or starts with a letter/`_`
        // (so `$1` parameters are not mistaken for dollar quotes).
        if b == b'$' {
            let mut j = i + 1;
            let tag_ok_start = bytes
                .get(j)
                .is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_');
            if bytes.get(j) != Some(&b'$') && tag_ok_start {
                while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
                    j += 1;
                }
            }
            if bytes.get(j) == Some(&b'$') {
                let tag = &input[i..=j];
                let body_start = j + 1;
                let mut end = bytes.len();
                let mut k = body_start;
                while k + tag.len() <= bytes.len() {
                    if &bytes[k..k + tag.len()] == tag.as_bytes() {
                        end = k + tag.len();
                        break;
                    }
                    k += 1;
                }
                toks.push(Tok {
                    kind: TokKind::Str,
                    start: i,
                    end,
                });
                i = end;
                continue;
            }
        }
        // Quoted identifiers ("..." / `...` with doubled-quote escape).
        if b == b'"' || b == b'`' {
            let quote = b;
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == quote {
                    if bytes.get(i + 1) == Some(&quote) {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            toks.push(Tok {
                kind: TokKind::QIdent,
                start,
                end: i,
            });
            continue;
        }
        // Word / keyword.
        if is_word_start(b) {
            let start = i;
            while i < bytes.len() && is_word_char(bytes[i]) {
                i += 1;
            }
            toks.push(Tok {
                kind: TokKind::Word,
                start,
                end: i,
            });
            continue;
        }
        // Number (possibly an interval like `500ms`).
        if b.is_ascii_digit() {
            let start = i;
            let mut saw_dot = false;
            let mut saw_exp = false;
            while i < bytes.len() {
                let c = bytes[i];
                if c.is_ascii_digit() {
                    i += 1;
                } else if c == b'.'
                    && !saw_dot
                    && !saw_exp
                    && bytes.get(i + 1).is_some_and(|n| n.is_ascii_digit())
                {
                    saw_dot = true;
                    i += 1;
                } else if (c == b'e' || c == b'E')
                    && !saw_exp
                    && bytes
                        .get(i + 1)
                        .is_some_and(|n| n.is_ascii_digit() || *n == b'+' || *n == b'-')
                {
                    saw_exp = true;
                    i += 1;
                    if bytes.get(i) == Some(&b'+') || bytes.get(i) == Some(&b'-') {
                        i += 1;
                    }
                } else {
                    break;
                }
            }
            if !saw_dot && !saw_exp && i < bytes.len() && is_word_start(bytes[i]) {
                while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
                    i += 1;
                }
                toks.push(Tok {
                    kind: TokKind::Interval,
                    start,
                    end: i,
                });
            } else {
                toks.push(Tok {
                    kind: TokKind::Number,
                    start,
                    end: i,
                });
            }
            continue;
        }
        // Punctuation / anything else: single-byte symbol token.
        let kind = if b.is_ascii_punctuation() {
            TokKind::Sym(b)
        } else {
            TokKind::Other
        };
        toks.push(Tok {
            kind,
            start: i,
            end: i + 1,
        });
        i += 1;
    }
    toks
}

pub(super) fn tok_text<'a>(input: &'a str, tok: &Tok) -> &'a str {
    input.get(tok.start..tok.end).unwrap_or("")
}

pub(super) fn is_word(input: &str, tok: Option<&Tok>, kw: &str) -> bool {
    match tok {
        Some(t) if t.kind == TokKind::Word => tok_text(input, t).eq_ignore_ascii_case(kw),
        _ => false,
    }
}

pub(super) fn is_sym(tok: Option<&Tok>, c: u8) -> bool {
    matches!(tok, Some(t) if t.kind == TokKind::Sym(c))
}

/// Unquoted identifier text (lowercased) or quoted identifier inner
/// text (with doubled quotes unescaped), for clause column names.
pub(super) fn ident_name(input: &str, tok: &Tok) -> Option<String> {
    match tok.kind {
        TokKind::Word => Some(tok_text(input, tok).to_ascii_lowercase()),
        TokKind::QIdent => {
            let text = tok_text(input, tok);
            let inner = text
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .or_else(|| text.strip_prefix('`').and_then(|s| s.strip_suffix('`')))
                .unwrap_or(text);
            let quote = if text.starts_with('`') { '`' } else { '"' };
            let mut out = String::with_capacity(inner.len());
            let mut chars = inner.chars().peekable();
            while let Some(ch) = chars.next() {
                if ch == quote && chars.peek() == Some(&quote) {
                    chars.next();
                }
                out.push(ch);
            }
            Some(out)
        }
        _ => None,
    }
}
