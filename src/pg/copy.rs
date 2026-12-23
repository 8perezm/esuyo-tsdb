//! Phase 7b: PostgreSQL `COPY` support.
//!
//! Format parsers are incremental across `CopyData` chunks and feed
//! the shared typed builder in `crate::sql::exec`. Atomic semantics
//! (design §3): chunks of `--copy-chunk-rows` (default 100k) land
//! invisibly under one transaction on the TX substrate; a single
//! commit marker at `CopyDone` publishes the whole load. Any
//! failure — parse error, cancel, disconnect — discards every
//! landed row and reports the error.

use pgwire::error::ErrorInfo;

use crate::decimal::Decimal;
use crate::sql::catalog::TableHandle;
use crate::sql::exec::{CopyTxState, PartitionedColumns, RawScalar};
use crate::sql::value::column_value;
use crate::types::{ColumnData, ColumnDef, ColumnType, Date};
use crate::Value;

// ---------------------------------------------------------------------------
// Spec parsing
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CopyDirection {
    In,
    Out,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CopyFormat {
    Text,
    Csv,
    Binary,
}

impl CopyFormat {
    /// Overall-format byte for CopyInResponse/CopyOutResponse:
    /// PostgreSQL has only text (0) and binary (1) on the wire —
    /// CSV is a text-format variant and must advertise 0 (libpq
    /// loaders reject unknown format codes such as 2).
    pub(crate) fn wire_code(self) -> i8 {
        match self {
            CopyFormat::Text | CopyFormat::Csv => 0,
            CopyFormat::Binary => 1,
        }
    }
}

/// Live-subscription parameters (PUBSUB design §4). `from_seq` /
/// `from_ordinal` are the client's opaque resume cursor; `None` for a
/// fresh live-only subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SubscribeSpec {
    pub from_seq: Option<u64>,
    pub from_ordinal: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CopySpec {
    pub table: String,
    /// `COPY (SELECT...) TO STDOUT`: the inner query text. `None` for
    /// the plain `COPY table TO STDOUT` form. Only `TO STDOUT` is parsed
    /// here; FROM STDIN with a query is invalid in PostgreSQL too.
    pub query: Option<String>,
    /// Server-side file path from `COPY... FROM '<path>'` / `TO '<path>'`.
    /// `None` for the STDIN/STDOUT forms. Enabled only when the server was
    /// started with `--copy-dir`; see `pg::copy_file`.
    pub file_path: Option<String>,
    /// `WITH (OVERWRITE)` on a `COPY TO '<path>'`. Without it, an
    /// existing target file is never replaced (default refuse).
    pub overwrite: bool,
    pub columns: Option<Vec<String>>,
    pub direction: CopyDirection,
    pub format: CopyFormat,
    pub delimiter: String,
    pub null_str: String,
    pub quote: u8,
    pub escape: Option<u8>,
    pub header: bool,
    /// `HEADER match`: the header line must exactly match the target
    /// column names (in number and order), as in PostgreSQL.
    pub header_match: bool,
    /// `SUBSCRIBE` turns the COPY-out into a long-lived commit-following
    /// feed (PUBSUB design §4.1). `None` for a normal bounded COPY.
    pub subscribe: Option<SubscribeSpec>,
}

#[derive(Debug)]
pub(crate) struct CopySpecError {
    pub code: &'static str,
    pub message: String,
}

fn spec_err(code: &'static str, msg: impl Into<String>) -> CopySpecError {
    CopySpecError {
        code,
        message: msg.into(),
    }
}

struct SpecCursor<'a> {
    b: &'a [u8],
    pos: usize,
}

impl<'a> SpecCursor<'a> {
    fn new(sql: &'a str) -> Self {
        SpecCursor {
            b: sql.as_bytes(),
            pos: 0,
        }
    }
    fn peek(&self) -> Option<u8> {
        self.b.get(self.pos).copied()
    }
    fn peek_at(&self, off: usize) -> Option<u8> {
        self.b.get(self.pos + off).copied()
    }
    fn skip_ws(&mut self) {
        loop {
            match self.peek() {
                Some(c) if c.is_ascii_whitespace() => self.pos += 1,
                Some(b'-') if self.peek_at(1) == Some(b'-') => {
                    while let Some(c) = self.peek() {
                        if c == b'\n' {
                            break;
                        }
                        self.pos += 1;
                    }
                }
                Some(b'/') if self.peek_at(1) == Some(b'*') => {
                    self.pos += 2;
                    let mut depth = 1usize;
                    while self.pos < self.b.len() && depth > 0 {
                        if self.peek() == Some(b'/') && self.peek_at(1) == Some(b'*') {
                            depth += 1;
                            self.pos += 2;
                        } else if self.peek() == Some(b'*') && self.peek_at(1) == Some(b'/') {
                            depth -= 1;
                            self.pos += 2;
                        } else {
                            self.pos += 1;
                        }
                    }
                }
                _ => break,
            }
        }
    }
    fn word(&mut self) -> Option<String> {
        self.skip_ws();
        match self.peek()? {
            b'"' => {
                self.pos += 1;
                let start = self.pos;
                let mut raw_end = self.pos;
                while raw_end < self.b.len() && self.b[raw_end] != b'"' {
                    raw_end += 1;
                }
                if raw_end >= self.b.len() {
                    return None;
                }
                let raw = std::str::from_utf8(&self.b[start..raw_end]).ok()?;
                self.pos = raw_end + 1;
                Some(raw.replace("\"\"", "\""))
            }
            c if c.is_ascii_alphabetic() || c == b'_' => {
                let start = self.pos;
                while let Some(c) = self.peek() {
                    if c.is_ascii_alphanumeric() || c == b'_' || c == b'$' {
                        self.pos += 1;
                    } else {
                        break;
                    }
                }
                Some(
                    std::str::from_utf8(&self.b[start..self.pos])
                        .ok()?
                        .to_ascii_lowercase(),
                )
            }
            _ => None,
        }
    }
    fn word_is(&mut self, want: &str) -> bool {
        let save = self.pos;
        match self.word() {
            Some(w) if w == want => true,
            _ => {
                self.pos = save;
                false
            }
        }
    }
    /// String literal: '...' ('' doubling) or E'...' (escapes).
    fn string_literal(&mut self) -> Option<String> {
        self.skip_ws();
        let is_escape =
            matches!(self.peek(), Some(b'E') | Some(b'e')) && self.peek_at(1) == Some(b'\'');
        if is_escape {
            self.pos += 1;
        }
        if self.peek() != Some(b'\'') {
            return None;
        }
        self.pos += 1;
        let mut out = String::new();
        loop {
            let c = self.peek()?;
            self.pos += 1;
            match c {
                b'\'' => {
                    if self.peek() == Some(b'\'') {
                        out.push('\'');
                        self.pos += 1;
                        continue;
                    }
                    return Some(out);
                }
                b'\\' if is_escape => {
                    let e = self.peek()?;
                    self.pos += 1;
                    match e {
                        b'b' => out.push('\u{8}'),
                        b'f' => out.push('\u{c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'x' => {
                            let mut val: u32 = 0;
                            for _ in 0..2 {
                                match self.peek().and_then(|c| (c as char).to_digit(16)) {
                                    Some(d) => {
                                        val = val * 16 + d;
                                        self.pos += 1;
                                    }
                                    None => break,
                                }
                            }
                            out.push(char::from_u32(val).unwrap_or('\u{fffd}'));
                        }
                        _ => {
                            let s = std::str::from_utf8(&self.b[self.pos - 1..]).ok()?;
                            let ch = s.chars().next()?;
                            self.pos += ch.len_utf8() - 1;
                            out.push(ch);
                        }
                    }
                }
                _ => {
                    let s = std::str::from_utf8(&self.b[self.pos - 1..]).ok()?;
                    let ch = s.chars().next()?;
                    self.pos += ch.len_utf8() - 1;
                    out.push(ch);
                }
            }
        }
    }
}

fn option_single_char(cur: &mut SpecCursor<'_>, what: &str) -> Result<String, CopySpecError> {
    let raw = cur
        .string_literal()
        .ok_or_else(|| spec_err("42601", format!("expected string value for COPY {what}")))?;
    // Lenient: clients commonly send '\t' (backslash-t) in a plain
    // string for a one-character delimiter class option.
    if raw.len() == 2 && raw.starts_with('\\') {
        let c = raw.chars().nth(1).unwrap_or('\\');
        let decoded = match c {
            't' => "\t",
            'n' => "\n",
            'r' => "\r",
            'b' => "\u{8}",
            'f' => "\u{c}",
            'v' => "\u{b}",
            '0' => "\0",
            other => {
                let mut s = String::new();
                s.push(other);
                return Ok(s);
            }
        };
        return Ok(decoded.to_string());
    }
    Ok(raw)
}

fn parse_option_value_word(cur: &mut SpecCursor<'_>) -> Option<String> {
    cur.skip_ws();
    if cur.peek() == Some(b'=') {
        cur.pos += 1;
    }
    cur.skip_ws();
    // PostgreSQL permits a quoted string literal for option values, and
    // asyncpg's COPY emits `FORMAT 'csv'`. Accept both that spelling and
    // the bare `FORMAT csv` form.
    if cur.peek() == Some(b'\'') {
        return cur.string_literal();
    }
    cur.word()
}

/// Consume a parenthesised `(... )` group at the cursor and return
/// the inner text verbatim. Single/double quotes (with doubling) and
/// nested parentheses are respected, so `WHERE x IN (1, 2)` and a
/// quoted `')'` round-trip unchanged.
fn parse_parenthesized_query(cur: &mut SpecCursor<'_>) -> Result<String, CopySpecError> {
    debug_assert_eq!(cur.peek(), Some(b'('));
    cur.pos += 1;
    let start = cur.pos;
    let mut depth = 1usize;
    let mut in_single = false;
    let mut in_double = false;
    while cur.pos < cur.b.len() {
        let c = cur.b[cur.pos];
        if in_single {
            if c == b'\'' {
                if cur.b.get(cur.pos + 1) == Some(&b'\'') {
                    cur.pos += 2;
                    continue;
                }
                in_single = false;
            }
            cur.pos += 1;
            continue;
        }
        if in_double {
            if c == b'"' {
                if cur.b.get(cur.pos + 1) == Some(&b'"') {
                    cur.pos += 2;
                    continue;
                }
                in_double = false;
            }
            cur.pos += 1;
            continue;
        }
        match c {
            b'\'' => in_single = true,
            b'"' => in_double = true,
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    let inner = std::str::from_utf8(&cur.b[start..cur.pos])
                        .map_err(|_| spec_err("42601", "invalid UTF-8 in COPY query"))?
                        .to_string();
                    cur.pos += 1;
                    return Ok(inner);
                }
            }
            _ => {}
        }
        cur.pos += 1;
    }
    Err(spec_err("42601", "unterminated COPY (query)"))
}

/// Parse a COPY statement. Errors are (sqlstate, message);
/// unsupported-but-valid forms use 0A000.
pub(crate) fn parse_copy_spec(sql: &str) -> Result<CopySpec, CopySpecError> {
    let mut cur = SpecCursor::new(sql);
    if !cur.word_is("copy") {
        return Err(spec_err("42601", "not a COPY statement"));
    }
    cur.skip_ws();
    let query = if cur.peek() == Some(b'(') {
        Some(parse_parenthesized_query(&mut cur)?)
    } else {
        None
    };
    let mut table = if query.is_some() {
        // A query source has no table name; `TO STDOUT` follows the ')'.
        String::new()
    } else {
        cur.word()
            .ok_or_else(|| spec_err("42601", "COPY requires a table name"))?
    };
    while query.is_none() && cur.peek() == Some(b'.') {
        cur.pos += 1;
        table = cur
            .word()
            .ok_or_else(|| spec_err("42601", "expected table name after '.' in COPY"))?;
    }
    let mut columns: Option<Vec<String>> = None;
    cur.skip_ws();
    if cur.peek() == Some(b'(') {
        cur.pos += 1;
        let mut cols = Vec::new();
        loop {
            let mut col = cur
                .word()
                .ok_or_else(|| spec_err("42601", "expected column name in COPY"))?;
            while cur.peek() == Some(b'.') {
                cur.pos += 1;
                col = cur
                    .word()
                    .ok_or_else(|| spec_err("42601", "expected column name in COPY"))?;
            }
            cols.push(col);
            cur.skip_ws();
            match cur.peek() {
                Some(b',') => cur.pos += 1,
                Some(b')') => {
                    cur.pos += 1;
                    break;
                }
                _ => return Err(spec_err("42601", "expected ',' or ')' in COPY column list")),
            }
        }
        columns = Some(cols);
    }
    let direction = if cur.word_is("from") {
        CopyDirection::In
    } else if cur.word_is("to") {
        CopyDirection::Out
    } else {
        return Err(spec_err("42601", "COPY requires FROM STDIN or TO STDOUT"));
    };
    if query.is_some() && direction == CopyDirection::In {
        return Err(spec_err(
            "0A000",
            "COPY (query) FROM STDIN is not supported by esuyo-tsdb",
        ));
    }
    cur.skip_ws();
    // A string literal here is a server-side file. The path is only
    // resolved when executing, against the operator's --copy-dir; the
    // parser accepts it syntactically regardless of whether the flag was
    // given so the runtime error can say how to enable the feature.
    let has_literal = cur.peek() == Some(b'\'')
        || (matches!(cur.peek(), Some(b'E') | Some(b'e')) && cur.peek_at(1) == Some(b'\''));
    let file_path = if has_literal {
        cur.string_literal()
    } else {
        None
    };
    if file_path.is_none() {
        if direction == CopyDirection::In {
            if !cur.word_is("stdin") {
                return Err(spec_err(
                    "0A000",
                    "COPY requires FROM STDIN or FROM '<server-side file>'",
                ));
            }
        } else if !cur.word_is("stdout") {
            return Err(spec_err(
                "0A000",
                "COPY requires TO STDOUT or TO '<server-side file>'",
            ));
        }
    }

    let mut spec = CopySpec {
        table,
        query,
        file_path,
        overwrite: false,
        columns,
        direction,
        format: CopyFormat::Text,
        delimiter: "\t".to_string(),
        null_str: "\\N".to_string(),
        quote: b'"',
        escape: None,
        header: false,
        header_match: false,
        subscribe: None,
    };
    let mut subscribe_seen = false;
    // PostgreSQL applies CSV's defaults per option: an explicitly given
    // DELIMITER/NULL/ESCAPE wins, while every option the client omitted
    // gets the CSV default (comma, unquoted empty, quote character).
    // Tracking "was this option given" instead of comparing the current
    // value against the text-format default is required so that, e.g.,
    // `WITH (FORMAT csv, NULL 'x')` still gets a comma delimiter.
    let mut delimiter_set = false;
    let mut null_set = false;
    let mut escape_set = false;

    // Option list: optional WITH/WITHOUT, then either a parenthesised
    // comma list or old-style bare options.
    loop {
        cur.skip_ws();
        match cur.peek() {
            None | Some(b';') => break,
            Some(b'(') => {
                cur.pos += 1;
                loop {
                    cur.skip_ws();
                    if cur.peek() == Some(b',') {
                        cur.pos += 1;
                        continue;
                    }
                    if cur.peek() == Some(b')') {
                        cur.pos += 1;
                        break;
                    }
                    if cur.peek().is_none() {
                        return Err(spec_err("42601", "unterminated COPY option list"));
                    }
                    parse_one_option(
                        &mut cur,
                        &mut spec,
                        &mut subscribe_seen,
                        &mut delimiter_set,
                        &mut null_set,
                        &mut escape_set,
                    )?;
                }
            }
            Some(_) => {
                if cur.word_is("with") {
                    continue;
                }
                if cur.word_is("without") {
                    // Historical `WITHOUT OIDS`: accepted and ignored.
                    let _ = cur.word_is("oids");
                    continue;
                }
                parse_one_option(
                    &mut cur,
                    &mut spec,
                    &mut subscribe_seen,
                    &mut delimiter_set,
                    &mut null_set,
                    &mut escape_set,
                )?;
            }
        }
    }
    cur.skip_ws();
    if cur.peek() == Some(b';') {
        cur.pos += 1;
        cur.skip_ws();
    }
    if cur.pos != cur.b.len() {
        return Err(spec_err("42601", "syntax error in COPY statement"));
    }
    if spec.format == CopyFormat::Csv {
        // Defaults are applied independently for each option: an
        // explicit value (including an explicit empty NULL) is
        // never replaced.
        if !delimiter_set {
            spec.delimiter = ",".to_string();
        }
        if !null_set {
            spec.null_str = String::new();
        }
        if !escape_set {
            spec.escape = Some(spec.quote);
        }
        // PostgreSQL rejects a CSV quote character equal to the
        // delimiter (22023, "COPY delimiter and quote must be
        // different") in both directions; oracle-probed on PG 18.7.
        if spec.delimiter.as_bytes() == [spec.quote] {
            return Err(spec_err(
                "22023",
                "COPY delimiter and quote must be different",
            ));
        }
    }
    if spec.format == CopyFormat::Binary && spec.header {
        return Err(spec_err("42601", "HEADER is not supported for binary COPY"));
    }
    if spec.header_match && spec.direction != CopyDirection::In {
        return Err(spec_err(
            "0A000",
            "HEADER MATCH is only supported for COPY FROM",
        ));
    }
    if spec.subscribe.is_some() {
        if !subscribe_seen {
            return Err(spec_err(
                "42601",
                "FROM_SEQ / FROM_ORDINAL require SUBSCRIBE",
            ));
        }
        if spec.direction != CopyDirection::Out {
            return Err(spec_err(
                "0A000",
                "SUBSCRIBE is only supported with COPY TO STDOUT",
            ));
        }
        if spec.file_path.is_some() {
            return Err(spec_err(
                "0A000",
                "SUBSCRIBE is only supported with COPY TO STDOUT, not a server-side file",
            ));
        }
    }
    if spec.overwrite {
        if spec.file_path.is_none() {
            return Err(spec_err(
                "0A000",
                "OVERWRITE is only valid with COPY TO '<server-side file>'",
            ));
        }
        if spec.direction == CopyDirection::In {
            return Err(spec_err(
                "0A000",
                "OVERWRITE is only valid with COPY TO, not COPY FROM",
            ));
        }
    }
    Ok(spec)
}

/// Parse an unsigned integer option value (`NAME = 123` or `NAME 123`).
fn parse_u64_option(cur: &mut SpecCursor<'_>, what: &str) -> Result<u64, CopySpecError> {
    let _ = cur.word_is("as");
    cur.skip_ws();
    if cur.peek() == Some(b'=') {
        cur.pos += 1;
    }
    cur.skip_ws();
    let raw = if cur.peek() == Some(b'\'') {
        cur.string_literal()
    } else {
        // `word()` only accepts identifiers (letters/underscore), so an
        // unquoted numeric cursor such as `FROM_SEQ 4210` needs its own
        // digit scan here.
        let start = cur.pos;
        while cur.peek().is_some_and(|c| c.is_ascii_digit()) {
            cur.pos += 1;
        }
        if cur.pos == start {
            None
        } else {
            std::str::from_utf8(&cur.b[start..cur.pos])
                .ok()
                .map(str::to_string)
        }
    }
    .ok_or_else(|| spec_err("42601", format!("expected value for COPY {what}")))?;
    raw.parse::<u64>().map_err(|_| {
        spec_err(
            "42601",
            format!("COPY {what} must be a non-negative integer"),
        )
    })
}

fn parse_one_option(
    cur: &mut SpecCursor<'_>,
    spec: &mut CopySpec,
    subscribe_seen: &mut bool,
    delimiter_set: &mut bool,
    null_set: &mut bool,
    escape_set: &mut bool,
) -> Result<(), CopySpecError> {
    let opt = cur
        .word()
        .ok_or_else(|| spec_err("42601", "expected COPY option"))?;
    match opt.as_str() {
        "format" => {
            let v = parse_option_value_word(cur)
                .ok_or_else(|| spec_err("42601", "COPY FORMAT requires a value"))?;
            spec.format = match v.as_str() {
                "text" => CopyFormat::Text,
                "csv" => CopyFormat::Csv,
                "binary" => CopyFormat::Binary,
                other => {
                    return Err(spec_err(
                        "42601",
                        format!("unrecognized COPY format \"{other}\""),
                    ))
                }
            };
        }
        "csv" => {
            spec.format = CopyFormat::Csv;
        }
        "header" => {
            spec.header = true;
            spec.header_match = false;
            // Optional boolean/match word; do not swallow the next option.
            let save = cur.pos;
            match cur.word() {
                Some(w)
                    if matches!(
                        w.as_str(),
                        "true" | "false" | "on" | "off" | "yes" | "no" | "1" | "0" | "match"
                    ) =>
                {
                    spec.header = matches!(w.as_str(), "true" | "on" | "yes" | "1" | "match");
                    spec.header_match = w.as_str() == "match";
                }
                _ => cur.pos = save,
            }
        }
        "delimiter" => {
            let _ = cur.word_is("as");
            cur.skip_ws();
            if cur.peek() == Some(b'=') {
                cur.pos += 1;
            }
            let v = option_single_char(cur, "DELIMITER")?;
            // PostgreSQL requires a single *one-byte* character: a
            // multibyte character (e.g. 'é') is rejected outright
            // rather than being silently truncated to its first byte.
            if v.len() != 1 {
                return Err(spec_err(
                    "42601",
                    format!("COPY DELIMITER must be a single byte, got {v:?}"),
                ));
            }
            spec.delimiter = v;
            *delimiter_set = true;
        }
        "null" => {
            let _ = cur.word_is("as");
            cur.skip_ws();
            if cur.peek() == Some(b'=') {
                cur.pos += 1;
            }
            spec.null_str = cur
                .string_literal()
                .ok_or_else(|| spec_err("42601", "expected string value for COPY NULL"))?;
            *null_set = true;
        }
        "quote" => {
            let _ = cur.word_is("as");
            cur.skip_ws();
            if cur.peek() == Some(b'=') {
                cur.pos += 1;
            }
            let v = option_single_char(cur, "QUOTE")?;
            let mut chars = v.chars();
            let ch = chars.next().unwrap_or('"');
            if chars.next().is_some() || !ch.is_ascii() {
                return Err(spec_err(
                    "42601",
                    "COPY QUOTE must be a single ASCII character",
                ));
            }
            spec.quote = ch as u8;
        }
        "escape" => {
            let _ = cur.word_is("as");
            cur.skip_ws();
            if cur.peek() == Some(b'=') {
                cur.pos += 1;
            }
            let v = option_single_char(cur, "ESCAPE")?;
            *escape_set = true;
            if v.is_empty() {
                // PostgreSQL 18 rejects an empty COPY escape
                // (0A000, "COPY escape must be a single one-byte
                // character"); disabling escaping is not a COPY
                // spelling. Verified against the PG 18 oracle.
                return Err(spec_err(
                    "0A000",
                    "COPY escape must be a single one-byte character",
                ));
            } else {
                let ch = v.chars().next().unwrap_or('"');
                if v.chars().count() != 1 || !ch.is_ascii() {
                    return Err(spec_err(
                        "42601",
                        "COPY ESCAPE must be a single ASCII character",
                    ));
                }
                spec.escape = Some(ch as u8);
            }
        }
        "encoding" => {
            let _ = cur.word_is("as");
            cur.skip_ws();
            if cur.peek() == Some(b'=') {
                cur.pos += 1;
            }
            let v = if cur.peek() == Some(b'\'') {
                cur.string_literal()
            } else {
                cur.word()
            }
            .ok_or_else(|| spec_err("42601", "expected value for COPY ENCODING"))?;
            let norm = v.replace(['-', '_'], "").to_ascii_lowercase();
            if norm != "utf8" && norm != "sqlascii" {
                return Err(spec_err(
                    "0A000",
                    format!("COPY ENCODING {v:?} is not supported (only UTF8)"),
                ));
            }
        }
        "overwrite" => {
            // Explicit opt-in for replacing an existing COPY TO target.
            // A bare `OVERWRITE` means true; `= false` disables it.
            spec.overwrite = true;
            cur.skip_ws();
            if cur.peek() == Some(b'=') {
                cur.pos += 1;
                cur.skip_ws();
                let v = cur
                    .word()
                    .or_else(|| cur.string_literal())
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                match v.as_str() {
                    "true" | "on" | "yes" | "1" => spec.overwrite = true,
                    "false" | "off" | "no" | "0" => spec.overwrite = false,
                    _ => return Err(spec_err("42601", "COPY OVERWRITE expects true or false")),
                }
            }
        }
        "subscribe" => {
            *subscribe_seen = true;
            spec.subscribe.get_or_insert(SubscribeSpec {
                from_seq: None,
                from_ordinal: 0,
            });
        }
        "from_seq" | "from_ordinal" => {
            // These options only have meaning together with SUBSCRIBE;
            // validate that at parse completion.
            let value = parse_u64_option(cur, &opt.to_ascii_uppercase())?;
            let s = spec.subscribe.get_or_insert(SubscribeSpec {
                from_seq: None,
                from_ordinal: 0,
            });
            if opt == "from_seq" {
                s.from_seq = Some(value);
            } else {
                s.from_ordinal = value;
            }
        }
        other => {
            return Err(spec_err(
                "0A000",
                format!("COPY option {other} is not supported by esuyo-tsdb"),
            ));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// COPY IN state + incremental parsers
// ---------------------------------------------------------------------------

pub(crate) struct CopyInState {
    pub spec: CopySpec,
    pub handle: Arc<TableHandle>,
    /// Kept for the `Drop` abort (the dropper may be an async task
    /// with no engine at hand).
    engine: Arc<crate::Engine>,
    /// Atomic-COPY transaction frontend; `None` only before `new`
    /// wires it. Rows count as committed only after its commit
    /// marker succeeds (see `finish`).
    tx: Option<CopyTxState>,
    pub target_defs: Vec<ColumnDef>,
    pub builder: PartitionedColumns,
    pub parser: CopyParser,
    pub committed_rows: u64,
    pub error: Option<ErrorInfo>,
    /// 1-based physical line (text/CSV) or row (binary) most recently
    /// completed. Used to give COPY data errors a location instead of
    /// the bare "invalid double literal" reported at CopyDone.
    line_no: u64,
    /// Per-COPY cancellation token (deadline + CancelRequest
    /// watcher): checked before each feed, at every chunk land, and
    /// at commit. A cancel discards the whole load (atomic COPY).
    pub cancel_token: Option<Arc<crate::CancelToken>>,
    chunk_rows: u64,
    /// Explicit-transaction staging (see the TRANSACTIONS design notes):
    /// when set, builder flushes accumulate in `staged_partitions`
    /// and merge into the session's staged buffer only at a
    /// successful CopyDone; the COPY frontend transaction itself
    /// never lands or commits. Any COPY error discards the temp
    /// buffer whole, exactly like an autocommit COPY abort.
    stage_session: Option<u64>,
    /// Byte bound for in-block staging, resolved by the COPY
    /// handler at COPY start (session `SET esuyo_query_memory_limit`
    /// wins over the server flag). The COPY protocol path runs with
    /// no statement memory guard installed on this thread, so
    /// `Engine::explicit_tx_limit` cannot see the per-session
    /// override here — the handler resolves and passes it instead
    /// (review D2). `None` outside a block.
    stage_limit: Option<u64>,
    staged_partitions: std::collections::BTreeMap<Date, Vec<ColumnData>>,
    staged_rows: u64,
    staged_bytes: u64,
    /// Env-gated profiling accumulators (`ESUYO_COPY_PROFILE=1`,
    /// Phase 7d item 4): nanoseconds in parser feed vs builder
    /// flush/append, printed at finish.
    parse_ns: u64,
    flush_ns: u64,
    /// Sub-timer inside `parse_ns`: time in `builder.push_row`
    /// (typed conversion + column pushes) vs frame splitting.
    push_ns: u64,
    /// session zone resolved once per COPY statement (lazily
    /// on first timestamptz text field) for `push_row_fields`
    /// pre-parsing. A session zone cannot change mid-COPY (the
    /// session is busy streaming), so one resolution is exact.
    zone: Option<crate::sql::tz::Zone>,
    /// number of timestamptz target columns (precomputed in
    /// `new`); ≥2 selects the error-context-preserving capture in
    /// `push_row_fields` without any per-row scan.
    tstz_def_count: usize,
    /// decided ONCE per COPY statement: text-format COPY
    /// into a table with a timestamptz column needs the
    /// `push_row_fields` pre-parse; binary COPY fields arrive
    /// already typed (kind == target kind), so the loop is skipped
    /// wholesale instead of variant-matching every field per row.
    preparse_tstz_text: bool,
    /// Session key of the RowExclusive table lock this COPY holds
    /// (#331 decision 1): a landing (non-staged) COPY takes the same
    /// RowExclusive lock an autocommit INSERT takes, so a concurrent
    /// ALTER's AccessExclusive waits for the COPY to commit/abort
    /// instead of meeting schema-less `.seg-*` staging mid-publish.
    /// `None` when staged in an explicit block (nothing lands on
    /// disk during streaming) or when the session already held the
    /// lock (`preexisting` — not ours to release).
    copy_lock_sid: Option<u64>,
}

use std::sync::Arc;

fn data_err(msg: impl Into<String>) -> ErrorInfo {
    super::err_info("22P02", msg.into())
}

/// Protocol violation (PostgreSQL SQLSTATE 22P04): data arriving
/// after the COPY EOF marker, or a COPY binary header repeated
/// mid-stream. Before Phase 7d this was silently discarded, so a
/// client framing bug could lose almost a whole load behind a
/// success response (Bug #15).
fn proto_err(msg: impl Into<String>) -> ErrorInfo {
    super::err_info("22P04", msg.into())
}

fn after_eof_err() -> ErrorInfo {
    proto_err("received copy data after EOF marker")
}

fn utf8_err() -> ErrorInfo {
    // PostgreSQL: 22021 (character_not_in_repertoire) for an invalid
    // byte sequence in COPY input.
    super::err_info("22021", "invalid UTF-8 in COPY data".to_string())
}

/// Structural COPY parse errors (field-count, header-line and
/// unterminated-quoted-field problems): PostgreSQL reports these
/// with SQLSTATE 22P04, not the 22P02 of a value conversion failure.
/// Verified against the PostgreSQL 18 oracle (missing/extra data,
/// header mismatch, unterminated CSV quoted field are all 22P04).
fn copy_parse_err(msg: impl Into<String>) -> ErrorInfo {
    super::err_info("22P04", msg.into())
}

fn nul_err() -> ErrorInfo {
    // PostgreSQL: 22021 for a NUL byte in COPY text data.
    super::err_info("22021", "invalid NUL byte in COPY data".to_string())
}

/// Hard bound on bytes buffered for one incomplete COPY row/field/header.
/// COPY data arrives in many small CopyData frames, so a client that
/// never terminates a row could otherwise grow parser state without
/// bound. 16 MiB matches the default `--max-message-bytes` ceiling.
const MAX_INCOMPLETE_COPY_BYTES: usize = 16 * 1024 * 1024;

fn copy_too_large_err(what: &str) -> ErrorInfo {
    data_err(format!(
        "COPY {what} exceeds the maximum incomplete row size ({MAX_INCOMPLETE_COPY_BYTES} bytes)"
    ))
}

/// `ESUYO_COPY_PROFILE=1` phase timers (see `CopyInState` fields).
/// Checked once; timing calls are skipped entirely when off so
/// the profiling fields cost nothing on the hot path.
fn copy_profile_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("ESUYO_COPY_PROFILE").is_some())
}

pub(crate) enum CopyParser {
    Text(TextParser),
    Csv(CsvParser),
    Binary(BinaryParser),
    /// Placeholder while the real parser is taken out for feeding.
    #[allow(dead_code)]
    Empty,
}

pub(crate) struct TextParser {
    pending: Vec<u8>,
    header_pending: bool,
    finished: bool,
}

/// Row-terminator style of a CSV stream. PostgreSQL requires one
/// consistent style per COPY: the first unquoted row terminator fixes
/// it, and a terminator of another style is an error ("unquoted
/// carriage return found in data" / "unquoted newline found in
/// data", 22P04) — oracle-probed for LF/CRLF/CR mixes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum EolStyle {
    Lf,
    Crlf,
    Cr,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CsvState {
    StartField,
    Unquoted,
    Quoted,
    QuotedEscape,
    QuoteSeen,
    AfterQuote,
}

pub(crate) struct CsvParser {
    state: CsvState,
    field: Vec<u8>,
    /// Recycled field buffers (Phase 7d item 4): previously all
    /// but one field buffer per row were dropped and reallocated
    /// every row (3 allocs/row for a 4-column row).
    pool: Vec<Vec<u8>>,
    field_quoted: bool,
    row: Vec<(Vec<u8>, bool)>,
    header_pending: bool,
    skip_lf: bool,
    /// First row-terminator style seen (see [`EolStyle`]).
    eol_style: Option<EolStyle>,
    /// A CR row terminator was the last byte of a chunk: whether it
    /// was a bare CR or half of a CRLF is decided by the next byte
    /// (or EOF, for a bare CR), which also settles the style check.
    cr_pending: bool,
}

pub(crate) struct BinaryParser {
    buffer: Vec<u8>,
    header_parsed: bool,
    finished: bool,
    /// 0xFF bytes of PostgreSQL's optional 4-byte (-1) file trailer
    /// consumed after the 2-byte row terminator, across chunks.
    trailer_bytes: u8,
}

impl CopyInState {
    pub(crate) fn new(
        engine: Arc<crate::Engine>,
        spec: CopySpec,
        handle: Arc<TableHandle>,
        target_defs: Vec<ColumnDef>,
        builder: PartitionedColumns,
        chunk_rows: usize,
        cancel_token: Arc<crate::CancelToken>,
        stage_session: Option<u64>,
        stage_limit: Option<u64>,
        memory_limit: Option<u64>,
    ) -> Result<Self, crate::Error> {
        // Materialized views refuse COPY FROM (42809), like INSERT.
        if engine.matview_exists(&spec.table) {
            return Err(crate::Error::WrongObjectType(format!(
                "relation {:?} is a materialized view; COPY FROM is refused — use REFRESH MATERIALIZED VIEW {}",
                spec.table, spec.table
            )));
        }
        // Synchronous mode/role gate (design §3.4): a follower or
        // read-only engine fails here, before CopyInResponse.
        // `memory_limit` is the handler-resolved per-statement
        // query-memory limit (session SET folded over the server
        // flag); it bounds the COPY's retained UNIQUE key set
        // (MED-1) since the data path runs with no statement guard.
        // #331 decision 1: a landing COPY holds the table's
        // RowExclusive lock (the lock an autocommit INSERT takes)
        // for the whole stream, taken BEFORE the tx begins so no
        // window exists where staging lands without the fence. The
        // wait is bounded by the statement token / `lock_timeout`
        // (55P03) inside `acquire_current_lock`. Staged (explicit
        // block) COPYs land nothing during streaming and skip it,
        // exactly like in-block INSERTs. The pg callers enter the
        // wire session around `new` (#337), so `current_lock_key()`
        // is the real session key (lock_timeout honoured) and every
        // release path frees the same key.
        let copy_lock_sid = if stage_session.is_none() {
            let sid = crate::sql::locks::current_lock_key();
            match engine.acquire_current_lock(
                handle.name(),
                crate::sql::locks::LockMode::RowExclusive,
                crate::sql::locks::LockWait::Wait,
                Some(&cancel_token),
            ) {
                // `preexisting`: the session already held a lock on
                // this table — not ours to release at COPY end.
                Ok(crate::sql::locks::AcquireOutcome::Granted { preexisting: false }) => Some(sid),
                Ok(_) => None,
                Err(e) => return Err(e),
            }
        } else {
            None
        };
        let tx = match CopyTxState::new(&engine, &handle, memory_limit.or(stage_limit)) {
            Ok(tx) => tx,
            Err(e) => {
                if let Some(sid) = copy_lock_sid {
                    engine.lock_manager().release(sid, handle.name());
                }
                return Err(e);
            }
        };
        let parser = match spec.format {
            CopyFormat::Text => CopyParser::Text(TextParser {
                pending: Vec::new(),
                header_pending: spec.header,
                finished: false,
            }),
            CopyFormat::Csv => CopyParser::Csv(CsvParser {
                state: CsvState::StartField,
                field: Vec::with_capacity(32),
                pool: Vec::new(),
                field_quoted: false,
                row: Vec::new(),
                header_pending: spec.header,
                skip_lf: false,
                eol_style: None,
                cr_pending: false,
            }),
            CopyFormat::Binary => CopyParser::Binary(BinaryParser {
                buffer: Vec::new(),
                header_parsed: false,
                finished: false,
                trailer_bytes: 0,
            }),
        };
        let tstz_def_count = target_defs.iter().filter(|d| d.is_timestamptz()).count();
        let preparse_tstz_text = spec.format != CopyFormat::Binary && tstz_def_count > 0;
        Ok(CopyInState {
            spec,
            handle,
            engine,
            tx: Some(tx),
            target_defs,
            builder,
            parser,
            committed_rows: 0,
            error: None,
            line_no: 0,
            cancel_token: Some(cancel_token),
            chunk_rows: chunk_rows.max(1) as u64,
            stage_session,
            stage_limit,
            staged_partitions: std::collections::BTreeMap::new(),
            staged_rows: 0,
            staged_bytes: 0,
            parse_ns: 0,
            flush_ns: 0,
            push_ns: 0,
            zone: None,
            tstz_def_count,
            preparse_tstz_text,
            copy_lock_sid,
        })
    }

    /// Abort the COPY transaction (idempotent; a no-op after a
    /// resolved commit). Runs on the caller's thread.
    pub(crate) fn abort_tx(&mut self) {
        if let Some(tx) = &mut self.tx {
            tx.abort(&self.engine, &self.handle);
        }
    }

    /// Release the RowExclusive table lock taken in `new` (#331),
    /// idempotent: finish (every path), Drop, and the `new` error
    /// path all funnel here via the taken session key.
    fn release_copy_lock(&mut self) {
        if let Some(sid) = self.copy_lock_sid.take() {
            self.engine.lock_manager().release(sid, self.handle.name());
        }
    }

    fn flush_builder(&mut self, engine: &crate::Engine) -> Result<(), ErrorInfo> {
        let started = copy_profile_enabled().then(std::time::Instant::now);
        let result = self.flush_builder_inner(engine);
        if let Some(s) = started {
            self.flush_ns += s.elapsed().as_nanos() as u64;
        }
        result
    }

    fn flush_builder_inner(&mut self, engine: &crate::Engine) -> Result<(), ErrorInfo> {
        if self.builder.is_empty() {
            return Ok(());
        }
        let partitions = self.builder.take_partitions();
        if let Some(sid) = self.stage_session {
            // Explicit transaction block: accumulate into the
            // per-COPY temp buffer (merged into the session buffer
            // only at a successful CopyDone). Bounded by the same
            // query memory limit as the session buffer itself.
            let added_bytes: u64 = partitions
                .iter()
                .map(|(_, cols)| crate::sql::explicit_tx::estimate_columns_bytes(cols))
                .sum();
            let added_rows: u64 = partitions
                .iter()
                .map(|(_, cols)| cols.first().map_or(0, ColumnData::len) as u64)
                .sum();
            // The handler-resolved session limit when staging;
            // the engine query (guard thread-local / server flag)
            // only as a fallback for direct constructors.
            let limit = self
                .stage_limit
                .unwrap_or_else(|| engine.explicit_tx_limit());
            let projected = engine
                .explicit_tx_buffer_bytes(sid)
                .saturating_add(self.staged_bytes)
                .saturating_add(added_bytes);
            if limit > 0 && projected > limit {
                return Err(super::err_info(
                    "53200",
                    format!(
                        "staged COPY data needs {projected} bytes, exceeding \
                         the query memory limit of {limit} bytes; the COPY \
                         was discarded and nothing was staged"
                    ),
                ));
            }
            crate::sql::explicit_tx::merge_partitions(&mut self.staged_partitions, partitions);
            self.staged_rows += added_rows;
            self.staged_bytes += added_bytes;
            return Ok(());
        }
        // Land invisibly under the COPY transaction; `committed_rows`
        // only advances at the commit marker in `finish`.
        let tx = self.tx.as_mut().ok_or_else(|| {
            super::err_info("XX000", "COPY transaction missing (internal)".to_string())
        })?;
        match tx.land(
            engine,
            &self.handle,
            partitions,
            self.cancel_token.as_deref(),
        ) {
            Ok(_) => Ok(()),
            Err(e) => Err(super::map_engine_error(&e)),
        }
    }

    /// Feed one CopyData chunk. Errors are stashed in `self.error`
    /// (the handler swallows data until CopyDone, like PostgreSQL).
    pub(crate) fn feed(&mut self, engine: &crate::Engine, data: &[u8]) {
        if self.error.is_some() {
            return;
        }
        if let Some(token) = &self.cancel_token {
            if let Err(e) = token.check() {
                self.error = Some(super::map_engine_error(&e));
                return;
            }
        }
        let mut parser = std::mem::replace(
            &mut self.parser,
            CopyParser::Text(TextParser {
                pending: Vec::new(),
                header_pending: false,
                finished: true,
            }),
        );
        let started = copy_profile_enabled().then(std::time::Instant::now);
        let result = match &mut parser {
            CopyParser::Text(p) => p.feed(data, self),
            CopyParser::Csv(p) => p.feed(data, self),
            CopyParser::Binary(p) => p.feed(data, self),
            CopyParser::Empty => Ok(()),
        };
        self.parser = parser;
        if let Some(s) = started {
            self.parse_ns += s.elapsed().as_nanos() as u64;
        }
        if let Err(e) = result {
            self.error = Some(e);
            return;
        }
        if self.builder.total_rows() >= self.chunk_rows {
            if let Err(e) = self.flush_builder(engine) {
                self.error = Some(e);
            }
        }
    }

    /// Finalize at CopyDone: flush parser tail + remaining builder.
    /// Returns total committed rows; `self.error` takes precedence.
    pub(crate) fn finish(&mut self, engine: &crate::Engine) -> u64 {
        if self.error.is_none() {
            if let Some(token) = &self.cancel_token {
                if let Err(e) = token.check() {
                    self.error = Some(super::map_engine_error(&e));
                }
            }
        }
        if self.error.is_none() {
            let mut parser = std::mem::replace(
                &mut self.parser,
                CopyParser::Text(TextParser {
                    pending: Vec::new(),
                    header_pending: false,
                    finished: true,
                }),
            );
            let result = match &mut parser {
                CopyParser::Text(p) => p.finish(self),
                CopyParser::Csv(p) => p.finish(self),
                CopyParser::Binary(p) => p.finish(self),
                CopyParser::Empty => Ok(()),
            };
            self.parser = parser;
            if let Err(e) = result {
                self.error = Some(e);
            }
        }
        if self.error.is_none() {
            // Land the final chunk, then publish everything at the
            // single commit marker (atomic COPY, design §3). A
            // land failure aborts below; a commit failure after the
            // marker is durable is outcome-unknown (the substrate
            // resolves it, never an abort past the marker).
            if let Err(e) = self.flush_builder(engine) {
                self.error = Some(e);
            }
        }
        if self.error.is_none() && self.stage_session.is_some() {
            // Successful COPY inside an explicit block: merge the
            // temp buffer into the session's staged buffer. The
            // COPY frontend transaction never began (nothing was
            // landed); abort_tx only unregisters it.
            let sid = self.stage_session.expect("checked above");
            let partitions: Vec<(Date, Vec<ColumnData>)> =
                std::mem::take(&mut self.staged_partitions)
                    .into_iter()
                    .collect();
            let table = self.spec.table.clone();
            // Statement-time NOT NULL / CHECK validation (constraints4):
            // PostgreSQL rejects a violating COPY row at the COPY
            // statement, not only at COMMIT. The authoritative
            // re-check at commit apply stays as the final guard.
            // (UNIQUE/PK-against-committed is checked by
            // `explicit_tx_stage_with_limit`; keyed tables refuse
            // COPY outright before this point.)
            let dict = engine.symbol_snapshot();
            let validation = crate::sql::constraints::validate_partitions(
                engine,
                &self.handle,
                &partitions,
                &dict,
                crate::sql::exec::wall_now_ns(),
            );
            match validation.and_then(|_| {
                engine.explicit_tx_stage_with_limit(sid, &table, partitions, self.stage_limit)
            }) {
                Ok(_) => {
                    self.committed_rows = self.staged_rows;
                }
                Err(e) => {
                    self.error = Some(super::map_engine_error(&e));
                }
            }
            self.abort_tx();
        } else if self.error.is_none() {
            let commit_result = match &mut self.tx {
                Some(tx) => {
                    let r = tx.commit(engine, &self.handle, self.cancel_token.as_deref());
                    let rows = tx.landed_rows();
                    let resolved = tx.is_resolved();
                    (r, rows, resolved)
                }
                None => (
                    Err(crate::Error::Repl(
                        "COPY transaction missing (internal)".into(),
                    )),
                    0,
                    true,
                ),
            };
            match commit_result {
                (Ok(()), rows, _) => {
                    self.committed_rows = rows;
                }
                (Err(e), _, resolved) => {
                    self.error = Some(super::map_engine_error(&e));
                    if !resolved {
                        self.abort_tx();
                    }
                }
            }
        } else {
            // Any parse/cancel/land failure discards the whole load.
            self.abort_tx();
        }
        if copy_profile_enabled() {
            eprintln!(
                "[copy-profile] format={:?} rows={} parse_ms={:.1} push_ms={:.1} flush_ms={:.1}",
                self.spec.format,
                self.committed_rows,
                self.parse_ns as f64 / 1e6,
                self.push_ns as f64 / 1e6,
                self.flush_ns as f64 / 1e6,
            );
        }
        // Every finish path (commit, abort, parse/cancel failure)
        // ends the COPY's hold on the table: a waiting ALTER's
        // AccessExclusive acquisition proceeds from here (#331).
        self.release_copy_lock();
        self.committed_rows
    }
}

/// A COPY state dropped without `finish` (client disconnect,
/// session teardown, a failed feed task) must not leave an open
/// transaction behind: abort it so its landed rows are discarded
/// and its append tokens/watermark block are released. A resolved
/// (committed/aborted) transaction is a no-op here.
impl Drop for CopyInState {
    fn drop(&mut self) {
        if let Some(tx) = &mut self.tx {
            tx.abort_on_drop(&self.engine, &self.handle);
        }
        self.release_copy_lock();
    }
}

/// Validate a `HEADER match` line against the target columns,
/// mirroring PostgreSQL (`NextCopyFromRawFields`): the field count
/// must equal the number of target columns and each field must be
/// exactly that column's name, in order. `None` marks a field that
/// matched the NULL string.
fn check_header_fields(state: &CopyInState, fields: &[Option<String>]) -> Result<(), ErrorInfo> {
    if fields.len() != state.target_defs.len() {
        return Err(copy_parse_err(format!(
            "wrong number of fields in header line: got {}, expected {}",
            fields.len(),
            state.target_defs.len()
        )));
    }
    for (i, (field, def)) in fields.iter().zip(state.target_defs.iter()).enumerate() {
        match field {
            None => {
                return Err(copy_parse_err(format!(
                    "column name mismatch in header line field {}: got null value (\"{}\"), expected \"{}\"",
                    i + 1,
                    state.spec.null_str,
                    def.name
                )));
            }
            Some(name) if name != &def.name => {
                return Err(copy_parse_err(format!(
                    "column name mismatch in header line field {}: got {:?}, expected {:?}",
                    i + 1,
                    name,
                    def.name
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Attach the COPY input location (and column, when known) to a data
/// error. PostgreSQL reports these with the physical line/column so a
/// single bad row in a million-row file can be found; previously COPY
/// reported only the bare conversion error at CopyDone.
fn located_copy_err(
    state: &CopyInState,
    e: &ErrorInfo,
    column: Option<&str>,
    line_content: Option<&str>,
) -> ErrorInfo {
    let where_ = if state.spec.format == CopyFormat::Binary {
        "row"
    } else {
        "line"
    };
    let message = match column {
        Some(name) => format!("{where_} {}: column {name:?}: {}", state.line_no, e.message),
        None => format!("{where_} {}: {}", state.line_no, e.message),
    };
    let mut out = super::err_info(&e.code, message);
    out.severity = e.severity.clone();
    if let Some(name) = column {
        out.column = Some(name.to_string());
    }
    // PostgreSQL attaches the offending input line as CONTEXT
    // (`COPY t, line 1, column ts: "3<TAB>2026-... "`). Without it a
    // field-count error on text-format bytes sent to a CSV COPY
    // reads as "missing data for column ts" with no hint that the
    // row is tab-delimited (durability-audit incidental finding):
    // the line content makes the actual format mismatch obvious.
    let mut context = format!("COPY {}, {where_} {}", state.spec.table, state.line_no);
    if let Some(name) = column {
        context.push_str(&format!(", column {name}"));
    }
    if let Some(line) = line_content {
        context.push_str(&format!(": \"{line}\""));
    }
    out.where_context = Some(context);
    out
}

/// Re-join parsed fields with the COPY delimiter for error CONTEXT
/// (see [`located_copy_err`]); bounded so a huge field cannot make
/// the error message unbounded.
fn copy_line_context(state: &CopyInState, fields: &[RawScalar<'_>]) -> String {
    const MAX_CONTEXT: usize = 512;
    let delim = state.spec.delimiter.chars().next().unwrap_or('\t');
    let mut joined = String::new();
    for (i, field) in fields.iter().enumerate() {
        if i > 0 {
            joined.push(delim);
        }
        match field {
            RawScalar::Null | RawScalar::Default => joined.push_str(&state.spec.null_str),
            RawScalar::Text(s) => joined.push_str(s),
            RawScalar::OwnedText(s) => joined.push_str(s),
            other => joined.push_str(&format!("{other:?}")),
        }
        if joined.len() > MAX_CONTEXT {
            joined.truncate(MAX_CONTEXT);
            joined.push('…');
            break;
        }
    }
    joined
}

fn push_row_fields(state: &mut CopyInState, fields: &mut [RawScalar<'_>]) -> Result<(), ErrorInfo> {
    if fields.len() > state.target_defs.len() {
        // PostgreSQL reports extra data as soon as the field count
        // exceeds the target count, before converting any field.
        let line = copy_line_context(state, fields);
        return Err(located_copy_err(
            state,
            &copy_parse_err("extra data after last expected column"),
            None,
            Some(&line),
        ));
    }
    if fields.len() != state.target_defs.len() {
        // PostgreSQL converts the supplied fields first (in COPY
        // order) and only then reports a short/long row: a
        // tab-delimited line sent under FORMAT csv therefore fails
        // converting its single field to the first column's type,
        // not with "missing data". Probe-convert the supplied
        // fields (throwaway columns; failure path only, never the
        // hot path) and report the first conversion failure.
        let line = copy_line_context(state, fields);
        let supplied = fields.len().min(state.target_defs.len());
        for i in 0..supplied {
            let def = &state.target_defs[i];
            if def.is_timestamptz() {
                let text: Option<&str> = match &fields[i] {
                    RawScalar::Text(t) => Some(t),
                    RawScalar::OwnedText(t) => Some(t.as_str()),
                    _ => None,
                };
                if let Some(text) = text {
                    let zone = state
                        .zone
                        .get_or_insert_with(crate::sql::tz::current_zone)
                        .clone();
                    if let Err(e) = crate::sql::value::parse_timestamptz_ns(text, zone) {
                        let mapped = super::map_engine_error(&e);
                        return Err(located_copy_err(
                            state,
                            &mapped,
                            Some(def.name.as_str()),
                            Some(&line),
                        ));
                    }
                    continue;
                }
            }
            let mut probe = crate::sql::exec::empty_column_for_def(def);
            if let Err(e) = crate::sql::exec::push_typed(&mut probe, def, &fields[i]) {
                let mapped = super::map_engine_error(&e);
                return Err(located_copy_err(
                    state,
                    &mapped,
                    Some(def.name.as_str()),
                    Some(&line),
                ));
            }
        }
        let (msg, column) = if fields.len() < state.target_defs.len() {
            let idx = fields.len();
            let name = state.target_defs.get(idx).map_or("?", |d| d.name.as_str());
            (
                format!("missing data for column {name:?}"),
                Some(name.to_string()),
            )
        } else {
            ("extra data after last expected column".to_string(), None)
        };
        return Err(located_copy_err(
            state,
            &copy_parse_err(msg),
            column.as_deref(),
            Some(&line),
        ));
    }
    // (COPY lazy zone + single parse): timestamptz text fields
    // are parsed ONCE here with the session zone resolved once per
    // COPY statement, replaced IN PLACE by typed `TimestampTz`
    // scalars (no per-row allocation, no per-row scan: the variant
    // match rejects binary COPY's already-typed fields at once).
    // Previously each such field was parsed twice per row
    // (partition_date for the designated column, then push_typed),
    // each time re-fetching `current_zone()`. Stored ns is
    // identical: same parser, same text, and the zone cannot
    // change mid-COPY. For tables with ≥2 timestamptz columns the
    // error line context is captured just before the first
    // replacement, so a later field's parse failure still reports
    // the original line byte-identically (with ≤1 timestamptz
    // column the failing field is replaced only after its own
    // parse succeeds, so its context is likewise untouched).
    if state.preparse_tstz_text {
        let mut err_line: Option<String> = None;
        for i in 0..fields.len() {
            let text: &str = match &fields[i] {
                RawScalar::Text(t) => t,
                RawScalar::OwnedText(t) => t.as_str(),
                _ => continue,
            };
            if !state.target_defs[i].is_timestamptz() {
                continue;
            }
            let zone = state
                .zone
                .get_or_insert_with(crate::sql::tz::current_zone)
                .clone();
            match crate::sql::value::parse_timestamptz_ns(text, zone) {
                Ok(ns) => {
                    if state.tstz_def_count >= 2 && err_line.is_none() {
                        err_line = Some(copy_line_context(state, fields));
                    }
                    fields[i] = RawScalar::TimestampTz(ns);
                }
                Err(e) => {
                    let mapped = super::map_engine_error(&e);
                    let line = match err_line {
                        Some(l) => l,
                        None => copy_line_context(state, fields),
                    };
                    return Err(located_copy_err(
                        state,
                        &mapped,
                        Some(state.target_defs[i].name.as_str()),
                        Some(&line),
                    ));
                }
            }
        }
    }
    let started = copy_profile_enabled().then(std::time::Instant::now);
    let result = state.builder.push_row(fields);
    if let Some(s) = started {
        state.push_ns += s.elapsed().as_nanos() as u64;
    }
    result.map_err(|e| {
        // Find the offending field by replaying the conversion on a
        // throwaway buffer, in COPY field order. This runs only
        // after a failure, never on the successful hot path. When a
        // field conversion fails, its error (message and column)
        // wins over the builder's: the builder converts in its own
        // internal order (designated-timestamp extraction first),
        // PostgreSQL converts in field order, first failure first.
        // Non-conversion builder errors (constraints, closed
        // partitions) find no failing field and keep their message.
        let mut replay: Option<(String, ErrorInfo)> = None;
        for (def, field) in state.target_defs.iter().zip(fields.iter()) {
            let mut probe = crate::sql::exec::empty_column_for_def(def);
            if let Err(pe) = crate::sql::exec::push_typed(&mut probe, def, field) {
                replay = Some((def.name.clone(), super::map_engine_error(&pe)));
                break;
            }
        }
        let (column, mapped) = match replay {
            Some((name, mapped)) => (Some(name), mapped),
            None => (None, super::map_engine_error(&e)),
        };
        let line = copy_line_context(state, fields);
        located_copy_err(state, &mapped, column.as_deref(), Some(&line))
    })
}

// --- text -------------------------------------------------------------------

/// Unescape one raw text field; the bool reports whether a `\.`
/// token was consumed (an embedded end-of-copy marker, which the
/// caller rejects — PostgreSQL 22P04).
fn unescape_text_field(field: &str) -> (String, bool) {
    // Index-based scan over chars: `\x`/octal escapes peek
    // at following characters WITHOUT consuming a non-digit terminator
    // (it must be reprocessed normally — it may itself start an
    // escape). Consuming it was a Phase 7b fuzz find.
    // PostgreSQL 18.7 semantics (probed on the oracle): `\b \f \n \r
    // \t \v \\` are the letter escapes, `\xHH` takes 1-2 hex digits
    // (with no hex digit at all, `\x` is just `x`), `\NNN` takes up
    // to 3 octal digits, and a backslash before any other character
    // yields that character literally — so `\u` is `u` and `\U` is
    // `U`, not a unicode escape.
    let chars: Vec<char> = field.chars().collect();
    let mut out = String::with_capacity(field.len());
    let mut dot_marker = false;
    let mut i = 0usize;
    while i < chars.len() {
        let c = chars[i];
        i += 1;
        if c != '\\' {
            out.push(c);
            continue;
        }
        let Some(e) = chars.get(i).copied() else {
            out.push('\\');
            break;
        };
        i += 1;
        match e {
            'b' => out.push('\u{8}'),
            'f' => out.push('\u{c}'),
            'n' => out.push('\n'),
            'r' => out.push('\r'),
            't' => out.push('\t'),
            'v' => out.push('\u{b}'),
            '\\' => out.push('\\'),
            '.' => {
                dot_marker = true;
                out.push('.');
            }
            'x' => {
                let mut val: u32 = 0;
                let mut digits = 0usize;
                for _ in 0..2 {
                    match chars.get(i).copied().and_then(|c| c.to_digit(16)) {
                        Some(d) => {
                            val = val * 16 + d;
                            i += 1;
                            digits += 1;
                        }
                        None => break,
                    }
                }
                if digits == 0 {
                    // PostgreSQL: `\x` with no hex digit is a literal `x`.
                    out.push('x');
                } else {
                    out.push(char::from_u32(val).unwrap_or('\u{fffd}'));
                }
            }
            c @ '0'..='7' => {
                let mut val: u32 = c as u32 - '0' as u32;
                for _ in 0..2 {
                    match chars.get(i).copied() {
                        Some(nc @ '0'..='7') => {
                            val = val * 8 + (nc as u32 - '0' as u32);
                            i += 1;
                        }
                        _ => break,
                    }
                }
                out.push(char::from_u32(val).unwrap_or('\u{fffd}'));
            }
            other => out.push(other),
        }
    }
    (out, dot_marker)
}

/// Number of consecutive backslashes at the end of `s`.
fn trailing_backslashes(s: &str) -> usize {
    let b = s.as_bytes();
    let mut n = 0usize;
    while n < b.len() && b[b.len() - 1 - n] == b'\\' {
        n += 1;
    }
    n
}

/// Split a text-format COPY line into raw (still-escaped) fields,
/// also reporting whether the line carries an embedded `\.`
/// end-of-copy marker token (see [`contains_embedded_dot_marker`]).
///
/// A plain `split(delim)` is wrong when a field contains an escaped
/// delimiter (`\<TAB>` in legacy output our own encoder used to
/// emit, or `\|` under a custom delimiter): PostgreSQL scans
/// escapes while looking for delimiters, so the character after a
/// backslash — and the digits of a `\xHH` or `\NNN` escape — can
/// never be a delimiter. But the escape-aware scan is only needed
/// when an escaped delimiter (or, for a hex-digit delimiter, an
/// escape digit equal to it) actually occurs; the common cases
/// keep the plain fast split, and the marker scan runs only when
/// the bytes `\.` occur at all. Both pre-checks ride on memchr
/// substring search, so a typical COPY FROM line pays no per-char
/// scan beyond what the pre-existing unescape already did.
fn split_text_fields(text: &str, delim: char) -> (Vec<&str>, bool) {
    if !text.contains('\\') {
        return (text.split(delim).collect(), false);
    }
    let marker = text.contains("\\.") && contains_embedded_dot_marker(text);
    let needs_escaped_scan = !delim.is_ascii()
        || delim.is_ascii_hexdigit()
        || text
            .match_indices('\\')
            .any(|(i, _)| text[i + 1..].starts_with(delim));
    if !needs_escaped_scan {
        return (text.split(delim).collect(), marker);
    }
    let mut fields = Vec::new();
    let mut start = 0usize;
    let mut chars = text.char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        if c == '\\' {
            match chars.next() {
                None => break,
                Some((_, 'x')) => {
                    for _ in 0..2 {
                        match chars.peek() {
                            Some((_, h)) if h.is_ascii_hexdigit() => {
                                chars.next();
                            }
                            _ => break,
                        }
                    }
                }
                Some((_, e @ '0'..='7')) => {
                    let _ = e;
                    for _ in 0..2 {
                        match chars.peek() {
                            Some((_, d)) if ('0'..='7').contains(d) => {
                                chars.next();
                            }
                            _ => break,
                        }
                    }
                }
                Some(_) => {}
            }
        } else if c == delim {
            fields.push(&text[start..i]);
            start = i + c.len_utf8();
        }
    }
    fields.push(&text[start..]);
    (fields, marker)
}

/// True when the line contains a `\.` escape token. PostgreSQL
/// rejects such a line (`end-of-copy marker is not alone on its
/// line`, 22P04) unless the whole line is the marker, which
/// `process_text_line` handles before this is consulted. The scan
/// is escape-aware: `\\.` (escaped backslash, then a dot) and hex /
/// octal escapes that decode to a backslash or dot are ordinary
/// field content, exactly as in PostgreSQL.
fn contains_embedded_dot_marker(text: &str) -> bool {
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\\' {
            continue;
        }
        match chars.next() {
            None => break,
            Some('.') => return true,
            Some('x') => {
                for _ in 0..2 {
                    match chars.peek() {
                        Some(h) if h.is_ascii_hexdigit() => {
                            chars.next();
                        }
                        _ => break,
                    }
                }
            }
            Some('0'..='7') => {
                for _ in 0..2 {
                    match chars.peek() {
                        Some(d) if ('0'..='7').contains(d) => {
                            chars.next();
                        }
                        _ => break,
                    }
                }
            }
            Some(_) => {}
        }
    }
    false
}

/// True when a physical line ends with an odd run of backslashes:
/// the final backslash escapes the LF, so PostgreSQL continues the
/// logical line on the next physical line (the escaped LF becomes
/// field content). An even run is escaped backslashes and the LF
/// terminates the line.
fn line_ends_with_escaped_lf(line: &[u8]) -> bool {
    let mut run = 0usize;
    while run < line.len() && line[line.len() - 1 - run] == b'\\' {
        run += 1;
    }
    run % 2 == 1
}

/// `has_backslash` is the caller's `memchr(b'\\', line)` verdict:
/// when false the line cannot contain any escape, an escaped
/// delimiter or an embedded `\.` marker, so it takes the plain
/// pre-#217 split path with no per-field tests at all.
fn process_text_line<'a>(
    state: &mut CopyInState,
    line: &'a [u8],
    has_backslash: bool,
    header_pending: &mut bool,
    finished: &mut bool,
    scratch: &mut Vec<RawScalar<'a>>,
) -> Result<(), ErrorInfo> {
    state.line_no += 1;
    if line == b"\\." {
        if *header_pending && state.spec.header_match {
            // EOF where the header line should be: no header at all.
            return check_header_fields(state, &[]);
        }
        *finished = true;
        return Ok(());
    }
    // Text-format values are C strings in PostgreSQL clients; an
    // embedded NUL byte can never be stored faithfully, so reject it
    // (PostgreSQL likewise refuses NUL bytes in text COPY data).
    if line.contains(&0) {
        return Err(nul_err());
    }
    if *header_pending {
        *header_pending = false;
        if state.spec.header_match {
            let text = std::str::from_utf8(line).map_err(|_| utf8_err())?;
            let delim = state.spec.delimiter.chars().next().unwrap_or('\t');
            let null_str = state.spec.null_str.as_str();
            let mut fields: Vec<Option<String>> = Vec::new();
            let (raw_fields, dot_marker) = split_text_fields(text, delim);
            if dot_marker {
                return Err(copy_parse_err(
                    "end-of-copy marker is not alone on its line",
                ));
            }
            for field in raw_fields {
                if field == null_str {
                    fields.push(None);
                } else if field.contains('\\') {
                    let (unescaped, _) = unescape_text_field(field);
                    if unescaped.contains('\0') {
                        return Err(nul_err());
                    }
                    fields.push(Some(unescaped));
                } else {
                    fields.push(Some(field.to_string()));
                }
            }
            return check_header_fields(state, &fields);
        }
        return Ok(());
    }
    let text = std::str::from_utf8(line).map_err(|_| utf8_err())?;
    let delim = state.spec.delimiter.chars().next().unwrap_or('\t');
    let null_str = state.spec.null_str.as_str();
    scratch.clear();
    if !has_backslash {
        // The common case, exactly the pre-#217 path: plain split,
        // no allocation, no per-field escape tests. The caller's
        // memchr verdict guarantees no field here can contain a
        // backslash, so the old per-field `contains('\\')` check
        // would always be false.
        for field in text.split(delim) {
            if field == null_str {
                scratch.push(RawScalar::Null);
            } else {
                scratch.push(RawScalar::Text(field));
            }
        }
        return push_row_fields(state, scratch);
    }
    // Escape-aware path (only lines containing a backslash): plain
    // split first, redoing with the escape-aware splitter only if
    // an escaped delimiter actually occurs.
    // An escaped delimiter shows up as a field boundary preceded by
    // an odd run of backslashes (the last one escapes the delimiter
    // that plain split cut at); only then is the line re-split with
    // the escape-aware splitter. A hex-digit delimiter can also
    // hide inside `\xHH` digits, so it always takes the slow path.
    // The embedded-marker check rides on the unescape the fast path
    // already performs, so no extra scan is paid per line.
    let mut escaped_delim = delim.is_ascii_hexdigit();
    if !escaped_delim {
        let mut iter = text.split(delim).peekable();
        while let Some(field) = iter.next() {
            if iter.peek().is_some() && trailing_backslashes(field) % 2 == 1 {
                escaped_delim = true;
                break;
            }
            if field == null_str {
                scratch.push(RawScalar::Null);
            } else if field.contains('\\') {
                let (unescaped, dot_marker) = unescape_text_field(field);
                if dot_marker {
                    return Err(copy_parse_err(
                        "end-of-copy marker is not alone on its line",
                    ));
                }
                if unescaped.contains('\0') {
                    return Err(nul_err());
                }
                scratch.push(RawScalar::OwnedText(unescaped));
            } else {
                scratch.push(RawScalar::Text(field));
            }
        }
    }
    if escaped_delim {
        scratch.clear();
        let (raw_fields, dot_marker) = split_text_fields(text, delim);
        if dot_marker {
            return Err(copy_parse_err(
                "end-of-copy marker is not alone on its line",
            ));
        }
        for field in raw_fields {
            if field == null_str {
                scratch.push(RawScalar::Null);
            } else if field.contains('\\') {
                let (unescaped, _) = unescape_text_field(field);
                if unescaped.contains('\0') {
                    return Err(nul_err());
                }
                scratch.push(RawScalar::OwnedText(unescaped));
            } else {
                scratch.push(RawScalar::Text(field));
            }
        }
    }
    push_row_fields(state, scratch)
}

impl TextParser {
    fn feed(&mut self, data: &[u8], state: &mut CopyInState) -> Result<(), ErrorInfo> {
        if self.finished {
            return if data.is_empty() {
                Ok(())
            } else {
                Err(after_eof_err())
            };
        }
        let mut scratch: Vec<RawScalar<'_>> = Vec::with_capacity(state.target_defs.len());
        // Fast path (Phase 7d item 4): with nothing buffered,
        // process complete lines straight out of `data` instead
        // of copying the chunk into `pending` first; only the
        // trailing partial line is buffered.
        if self.pending.is_empty() {
            let mut start = 0usize;
            // A physical line ending in an escaped LF continues on
            // the next physical line (PostgreSQL reads one logical
            // line); `logical` accumulates its segments joined by
            // the escaped LF bytes, only for such lines.
            let mut logical: Vec<u8> = Vec::new();
            let mut continuing = false;
            // Whole-chunk hoist: one memchr over the receive buffer
            // decides whether ANY line below can need the
            // escape-aware path or a continuation test. A
            // backslash-free chunk (the typical finance load) then
            // splits with zero extra work per line.
            let chunk_has_backslash = memchr::memchr(b'\\', data).is_some();
            while let Some(rel) = memchr::memchr(b'\n', &data[start..]) {
                let pos = start + rel;
                if pos - start > MAX_INCOMPLETE_COPY_BYTES {
                    return Err(copy_too_large_err("text line"));
                }
                let mut line_end = pos;
                if line_end > start && data[line_end - 1] == b'\r' {
                    line_end -= 1;
                }
                let seg = &data[start..line_end];
                start = pos + 1;
                // One memchr decides this line's path, and only in a
                // mixed chunk (short-circuit: no scan at all when
                // the chunk is backslash-free or a continuation is
                // already being accumulated).
                let seg_has_backslash =
                    !continuing && chunk_has_backslash && memchr::memchr(b'\\', seg).is_some();
                if continuing {
                    logical.extend_from_slice(seg);
                    if line_ends_with_escaped_lf(seg) {
                        logical.push(b'\n');
                        if logical.len() > MAX_INCOMPLETE_COPY_BYTES {
                            return Err(copy_too_large_err("text line"));
                        }
                        continue;
                    }
                    continuing = false;
                    // A scratch scoped to this call: the shared
                    // `scratch` would keep `logical` borrowed across
                    // iterations and block its reuse below.
                    let result = {
                        let mut fresh: Vec<RawScalar<'_>> =
                            Vec::with_capacity(state.target_defs.len());
                        process_text_line(
                            state,
                            &logical,
                            true,
                            &mut self.header_pending,
                            &mut self.finished,
                            &mut fresh,
                        )
                    };
                    logical.clear();
                    result?;
                } else if seg_has_backslash && line_ends_with_escaped_lf(seg) {
                    logical.extend_from_slice(seg);
                    logical.push(b'\n');
                    continuing = true;
                    continue;
                } else {
                    let result = process_text_line(
                        state,
                        seg,
                        seg_has_backslash,
                        &mut self.header_pending,
                        &mut self.finished,
                        &mut scratch,
                    );
                    result?;
                }
                if self.finished {
                    return if start < data.len() {
                        Err(after_eof_err())
                    } else {
                        Ok(())
                    };
                }
            }
            if continuing {
                self.pending.extend_from_slice(&logical);
            }
            self.pending.extend_from_slice(&data[start..]);
            if self.pending.len() > MAX_INCOMPLETE_COPY_BYTES {
                self.pending.clear();
                return Err(copy_too_large_err("text line"));
            }
            return Ok(());
        }
        self.pending.extend_from_slice(data);
        let mut start = 0usize;
        // Start of the current logical line: a physical line ending
        // in an escaped LF does not complete it (see the fast path).
        let mut logical_start = 0usize;
        while let Some(rel) = memchr::memchr(b'\n', &self.pending[start..]) {
            let pos = start + rel;
            if pos - logical_start > MAX_INCOMPLETE_COPY_BYTES {
                self.pending.clear();
                return Err(copy_too_large_err("text line"));
            }
            let mut line_end = pos;
            if line_end > logical_start && self.pending[line_end - 1] == b'\r' {
                line_end -= 1;
            }
            start = pos + 1;
            // One memchr over the logical line: no backslash means
            // no continuation is possible and the plain split path
            // applies (see process_text_line).
            let seg_has_backslash =
                memchr::memchr(b'\\', &self.pending[logical_start..line_end]).is_some();
            if seg_has_backslash
                && line_ends_with_escaped_lf(&self.pending[logical_start..line_end])
            {
                // The segment check above uses the whole logical
                // line so far; its tail is this physical line, so
                // an odd trailing run still means continuation.
                continue;
            }
            let result = process_text_line(
                state,
                &self.pending[logical_start..line_end],
                seg_has_backslash,
                &mut self.header_pending,
                &mut self.finished,
                &mut scratch,
            );
            result?;
            logical_start = start;
            if self.finished {
                // `\.` seen: anything already buffered past it (in
                // this same CopyData) is data after EOF.
                let extra = self.pending.len() > start;
                self.pending.clear();
                return if extra { Err(after_eof_err()) } else { Ok(()) };
            }
        }
        if logical_start > 0 {
            self.pending.drain(..logical_start);
        }
        if self.pending.len() > MAX_INCOMPLETE_COPY_BYTES {
            self.pending.clear();
            return Err(copy_too_large_err("text line"));
        }
        Ok(())
    }

    fn finish(&mut self, state: &mut CopyInState) -> Result<(), ErrorInfo> {
        if self.finished {
            return Ok(());
        }
        if self.pending.is_empty() {
            // No header line was ever seen.
            return if self.header_pending && state.spec.header_match {
                check_header_fields(state, &[])
            } else {
                Ok(())
            };
        }
        let mut line = std::mem::take(&mut self.pending);
        if line.last() == Some(&b'\r') {
            line.pop();
        }
        let mut scratch: Vec<RawScalar<'_>> = Vec::with_capacity(state.target_defs.len());
        let has_backslash = memchr::memchr(b'\\', &line).is_some();
        process_text_line(
            state,
            &line,
            has_backslash,
            &mut self.header_pending,
            &mut self.finished,
            &mut scratch,
        )
    }
}

// --- csv --------------------------------------------------------------------

impl CsvParser {
    fn end_field(&mut self) {
        let bytes = std::mem::take(&mut self.field);
        let quoted = self.field_quoted;
        self.row.push((bytes, quoted));
        self.field = self.pool.pop().unwrap_or_default();
        self.field_quoted = false;
        self.state = CsvState::StartField;
    }

    /// Field-count validation happens at row end (`push_row_fields` /
    /// the header check), matching PostgreSQL: it converts the
    /// supplied fields first and only then reports missing/extra
    /// data (and, for a header line, a wrong header count). Failing
    /// here as soon as the count exceeded the targets pre-empted
    /// both errors with a generic size error. Memory stays bounded
    /// by `check_pending_size` at each chunk end.
    fn check_fields(&self, _state: &CopyInState) -> Result<(), ErrorInfo> {
        Ok(())
    }

    /// Bound the bytes of the row left unterminated at the end of a
    /// chunk (within one chunk the frame limit already bounds it).
    fn check_pending_size(&self) -> Result<(), ErrorInfo> {
        let total: usize = self.field.len() + self.row.iter().map(|(b, _)| b.len()).sum::<usize>();
        if total > MAX_INCOMPLETE_COPY_BYTES {
            return Err(copy_too_large_err("csv field"));
        }
        Ok(())
    }

    fn clear_row_buffers(&mut self) {
        // Recycle every field buffer into the pool (bounded, so a
        // single very wide row cannot pin unbounded spares).
        let row = std::mem::take(&mut self.row);
        for (mut buf, _) in row {
            if self.pool.len() < 64 {
                buf.clear();
                self.pool.push(buf);
            }
        }
    }

    /// Classify a CR terminator (bare CR or CRLF) against the
    /// stream's established EOL style.
    fn classify_cr(&mut self, is_crlf: bool) -> Result<(), ErrorInfo> {
        let style = if is_crlf {
            EolStyle::Crlf
        } else {
            EolStyle::Cr
        };
        match self.eol_style {
            None => self.eol_style = Some(style),
            Some(s) if s == style => {}
            Some(_) => {
                return Err(copy_parse_err("unquoted carriage return found in data"));
            }
        }
        Ok(())
    }

    /// End a row at a bare LF terminator, enforcing EOL consistency.
    fn end_row_lf(&mut self, state: &mut CopyInState) -> Result<(), ErrorInfo> {
        match self.eol_style {
            None => self.eol_style = Some(EolStyle::Lf),
            Some(EolStyle::Lf) => {}
            Some(EolStyle::Crlf) | Some(EolStyle::Cr) => {
                return Err(copy_parse_err("unquoted newline found in data"));
            }
        }
        self.end_row(state)
    }

    /// End a row at a CR terminator. `next_is_lf` is Some when the
    /// following byte is already in this chunk; None at a chunk
    /// boundary defers classification to the next byte (or EOF).
    fn end_row_cr(
        &mut self,
        state: &mut CopyInState,
        next_is_lf: Option<bool>,
    ) -> Result<(), ErrorInfo> {
        self.skip_lf = true;
        match next_is_lf {
            Some(is_lf) => {
                self.classify_cr(is_lf)?;
                self.end_row(state)
            }
            // Chunk boundary: do not end the row yet. PostgreSQL
            // classifies the terminator (and its style error) before
            // the row's own field errors; ending the row here would
            // report e.g. missing data first. The row is ended at
            // the next chunk (or EOF) once classified.
            None => {
                self.cr_pending = true;
                Ok(())
            }
        }
    }

    fn end_row(&mut self, state: &mut CopyInState) -> Result<(), ErrorInfo> {
        state.line_no += 1;
        self.end_field();
        if self.header_pending {
            self.header_pending = false;
            if state.spec.header_match {
                let null_bytes = state.spec.null_str.as_bytes();
                let mut header: Vec<Option<String>> = Vec::with_capacity(self.row.len());
                let mut result = Ok(());
                for (bytes, quoted) in &self.row {
                    if !quoted && bytes.as_slice() == null_bytes {
                        header.push(None);
                    } else if bytes.contains(&0) {
                        result = Err(nul_err());
                        break;
                    } else {
                        match std::str::from_utf8(bytes) {
                            Ok(s) => header.push(Some(s.to_string())),
                            Err(_) => {
                                result = Err(utf8_err());
                                break;
                            }
                        }
                    }
                }
                if result.is_ok() {
                    result = check_header_fields(state, &header);
                }
                self.clear_row_buffers();
                return result;
            }
            self.clear_row_buffers();
            return Ok(());
        }
        let null_bytes = state.spec.null_str.as_bytes();
        let mut fields: Vec<RawScalar<'_>> = Vec::with_capacity(self.row.len());
        for (bytes, quoted) in &self.row {
            if !quoted && bytes.as_slice() == null_bytes {
                fields.push(RawScalar::Null);
            } else {
                if bytes.contains(&0) {
                    return Err(nul_err());
                }
                let s = std::str::from_utf8(bytes).map_err(|_| utf8_err())?;
                fields.push(RawScalar::Text(s));
            }
        }
        let result = push_row_fields(state, &mut fields);
        self.clear_row_buffers();
        result
    }

    fn feed(&mut self, data: &[u8], state: &mut CopyInState) -> Result<(), ErrorInfo> {
        let delim = state
            .spec
            .delimiter
            .as_bytes()
            .first()
            .copied()
            .unwrap_or(b',');
        let quote = state.spec.quote;
        let escape = state.spec.escape;
        // Bytes that end an unquoted bulk scan, as a lookup table:
        // one load per byte instead of four compares (the scan is
        // the CSV parser hot loop). Index is a u8, so the compiler
        // elides the bounds check against the 256-entry table.
        let mut special = [false; 256];
        special[delim as usize] = true;
        special[quote as usize] = true;
        special[b'\n' as usize] = true;
        special[b'\r' as usize] = true;
        let mut i = 0usize;
        if self.cr_pending && !data.is_empty() {
            // The previous chunk ended with CR: this byte decides
            // bare-CR vs CRLF (and the EOL-style check); only then
            // does the deferred row end.
            self.classify_cr(data.first() == Some(&b'\n'))?;
            self.cr_pending = false;
            self.end_row(state)?;
        }
        if self.skip_lf {
            self.skip_lf = false;
            if data.first() == Some(&b'\n') {
                i = 1;
            }
        }
        while i < data.len() {
            // A `\r` row-end sets `skip_lf` mid-feed as well as at a
            // chunk boundary: swallow the paired `\n` here, otherwise
            // StartField would end a spurious empty row.
            if self.skip_lf {
                self.skip_lf = false;
                if data[i] == b'\n' {
                    i += 1;
                    continue;
                }
            }
            match self.state {
                CsvState::StartField => {
                    let byte = data[i];
                    if byte == quote {
                        i += 1;
                        self.field_quoted = true;
                        self.state = CsvState::Quoted;
                    } else if byte == delim {
                        i += 1;
                        self.end_field();
                        self.check_fields(state)?;
                    } else if byte == b'\n' {
                        i += 1;
                        self.end_row_lf(state)?;
                    } else if byte == b'\r' {
                        i += 1;
                        let next_is_lf = (i < data.len()).then(|| data[i] == b'\n');
                        self.end_row_cr(state, next_is_lf)?;
                    } else {
                        self.state = CsvState::Unquoted;
                    }
                }
                CsvState::Unquoted => {
                    // Bulk-scan to the next delimiter / row end / quote.
                    // PostgreSQL treats a quote char anywhere in a field
                    // as entering quoted mode (not only at field start):
                    // `a"b"c` reads as `abc`, and a lone mid-field quote
                    // makes the field unterminated at EOF.
                    let start = i;
                    while i < data.len() && !special[data[i] as usize] {
                        i += 1;
                    }
                    self.field.extend_from_slice(&data[start..i]);
                    self.check_fields(state)?;
                    if i >= data.len() {
                        break;
                    }
                    let byte = data[i];
                    i += 1;
                    if byte == delim {
                        self.end_field();
                        self.check_fields(state)?;
                    } else if byte == b'\n' {
                        self.end_row_lf(state)?;
                    } else if byte == quote {
                        // Mid-field quote: enter quoted mode without
                        // appending. `field_quoted` stays false (the
                        // field did not start quoted), as in PostgreSQL.
                        self.state = CsvState::Quoted;
                    } else {
                        let next_is_lf = (i < data.len()).then(|| data[i] == b'\n');
                        self.end_row_cr(state, next_is_lf)?;
                    }
                }
                CsvState::Quoted => {
                    // Bulk-scan to the next quote (or distinct escape).
                    let start = i;
                    while i < data.len() {
                        let b = data[i];
                        if b == quote {
                            break;
                        }
                        if escape.is_some() && escape != Some(quote) && Some(b) == escape {
                            break;
                        }
                        i += 1;
                    }
                    self.field.extend_from_slice(&data[start..i]);
                    self.check_fields(state)?;
                    if i >= data.len() {
                        break;
                    }
                    let byte = data[i];
                    i += 1;
                    if byte == quote {
                        self.state = CsvState::QuoteSeen;
                    } else {
                        self.state = CsvState::QuotedEscape;
                    }
                }
                CsvState::AfterQuote => {
                    let byte = data[i];
                    i += 1;
                    if byte == delim {
                        self.end_field();
                        self.check_fields(state)?;
                    } else if byte == b'\n' {
                        self.end_row_lf(state)?;
                    } else if byte == b'\r' {
                        let next_is_lf = (i < data.len()).then(|| data[i] == b'\n');
                        self.end_row_cr(state, next_is_lf)?;
                    } else if byte == quote {
                        // A quote after unquoted post-quote text re-enters
                        // quoted mode (`"ab"cd"ef"` reads as `abcdef`).
                        self.state = CsvState::Quoted;
                    } else {
                        self.field.push(byte);
                        self.check_fields(state)?;
                    }
                }
                CsvState::QuotedEscape => {
                    // PostgreSQL: the escape char is special only before
                    // the quote char or itself (`\"` -> `"`, `\\` -> `\`);
                    // before any other char both bytes are kept (`\q`
                    // reads as `\q`, `\,` inside quotes as `\,`).
                    let byte = data[i];
                    let esc = escape.unwrap_or(quote);
                    if byte == quote || byte == esc {
                        self.field.push(byte);
                    } else {
                        self.field.push(esc);
                        self.field.push(byte);
                    }
                    self.check_fields(state)?;
                    i += 1;
                    self.state = CsvState::Quoted;
                }
                CsvState::QuoteSeen => {
                    let byte = data[i];
                    i += 1;
                    if byte == quote {
                        // Doubled quote inside a quoted field is a literal
                        // quote only when the escape char is the quote char
                        // (the CSV default). With a distinct escape, the
                        // pair closes and reopens: nothing is appended
                        // (`"a""b"` with ESCAPE '\' reads as `ab`).
                        if escape == Some(quote) {
                            self.field.push(quote);
                            self.check_fields(state)?;
                        }
                        self.state = CsvState::Quoted;
                    } else if byte == delim {
                        self.end_field();
                        self.check_fields(state)?;
                    } else if byte == b'\n' {
                        self.end_row_lf(state)?;
                    } else if byte == b'\r' {
                        let next_is_lf = (i < data.len()).then(|| data[i] == b'\n');
                        self.end_row_cr(state, next_is_lf)?;
                    } else {
                        self.field.push(byte);
                        self.check_fields(state)?;
                        self.state = CsvState::AfterQuote;
                    }
                }
            }
        }
        self.check_pending_size()
    }

    fn finish(&mut self, state: &mut CopyInState) -> Result<(), ErrorInfo> {
        if self.cr_pending {
            // The stream ended right after CR: a bare-CR terminator.
            self.classify_cr(false)?;
            self.cr_pending = false;
        }
        match self.state {
            CsvState::Quoted | CsvState::QuotedEscape => {
                return Err(copy_parse_err("unterminated CSV quoted field"));
            }
            CsvState::QuoteSeen => {
                // closing quote was the last byte: fine
            }
            _ => {}
        }
        let has_pending = !self.field.is_empty()
            || self.field_quoted
            || !self.row.is_empty()
            || self.state == CsvState::QuoteSeen;
        if !has_pending && self.header_pending && state.spec.header_match {
            // No header line was ever seen.
            return check_header_fields(state, &[]);
        }
        if has_pending {
            self.end_row(state)?;
        }
        Ok(())
    }
}

// --- binary -----------------------------------------------------------------

const BINARY_HEADER: &[u8] = b"PGCOPY\n\xff\r\n\x00";

/// Typmod sentinel marking a COPY-out `Symbol` column that actually
/// carries INTERVAL results (`copy_out_column_defs`): binary COPY
/// encodes those in PostgreSQL's 16-byte interval form
/// (`time_us` i64 BE, days i32 BE, months i32 BE); text formats keep
/// the PostgreSQL interval text.
pub(crate) const OUT_INTERVAL_TYPMOD: i32 = -1186;

fn decode_binary_field<'a>(def: &ColumnDef, bytes: &'a [u8]) -> Result<RawScalar<'a>, ErrorInfo> {
    match def.ty {
        ColumnType::Bool => {
            if bytes.len() != 1 {
                return Err(data_err(format!(
                    "invalid binary boolean for column {:?}",
                    def.name
                )));
            }
            match bytes[0] {
                0 => Ok(RawScalar::Bool(false)),
                1 => Ok(RawScalar::Bool(true)),
                b => Err(data_err(format!(
                    "invalid binary boolean for column {:?}: {b}",
                    def.name
                ))),
            }
        }
        ColumnType::Short => {
            if bytes.len() != 2 {
                return Err(data_err(format!(
                    "invalid binary smallint for column {:?}",
                    def.name
                )));
            }
            Ok(RawScalar::Long(
                i16::from_be_bytes([bytes[0], bytes[1]]) as i64
            ))
        }
        ColumnType::Int => {
            if bytes.len() != 4 {
                return Err(data_err(format!(
                    "invalid binary integer for column {:?}",
                    def.name
                )));
            }
            Ok(RawScalar::Long(
                i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as i64,
            ))
        }
        ColumnType::Long => {
            let v: i64 = match bytes.len() {
                2 => i16::from_be_bytes([bytes[0], bytes[1]]) as i64,
                4 => i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as i64,
                8 => i64::from_be_bytes([
                    bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
                ]),
                _ => {
                    return Err(data_err(format!(
                        "invalid binary long for column {:?}",
                        def.name
                    )))
                }
            };
            Ok(RawScalar::Long(v))
        }
        ColumnType::Real => {
            if bytes.len() != 4 {
                return Err(data_err(format!(
                    "invalid binary real for column {:?}",
                    def.name
                )));
            }
            Ok(RawScalar::Float(
                f32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as f64,
            ))
        }
        ColumnType::Float => {
            let v: f64 = match bytes.len() {
                4 => f32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as f64,
                8 => f64::from_be_bytes([
                    bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
                ]),
                _ => {
                    return Err(data_err(format!(
                        "invalid binary double for column {:?}",
                        def.name
                    )))
                }
            };
            Ok(RawScalar::Float(v))
        }
        ColumnType::Timestamp => {
            // Binary DATE is PostgreSQL's signed 4-byte day count
            // (days since 2000-01-01); accept it for DATE columns
            // (the legacy 8-byte µs form stays accepted too).
            if def.is_date() && bytes.len() == 4 {
                let days = i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
                let ns = crate::sql::value::pg_days_to_date_ns(days).map_err(|_| {
                    data_err(format!("date out of range for column {:?}", def.name))
                })?;
                return Ok(RawScalar::Date(ns));
            }
            if bytes.len() != 8 {
                return Err(data_err(format!(
                    "invalid binary timestamp for column {:?}",
                    def.name
                )));
            }
            let us = i64::from_be_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            const PG_EPOCH_US: i64 = 946_684_800_000_000;
            // Binary TIME is microseconds since midnight (no epoch
            // shift); TIMESTAMPTZ shares the TIMESTAMP wire form.
            let ns = if def.is_time() {
                us.checked_mul(1_000)
                    .filter(|v| *v != i64::MIN)
                    .ok_or_else(|| data_err("time out of range in COPY binary"))?
            } else {
                us.checked_add(PG_EPOCH_US)
                    .and_then(|v| v.checked_mul(1_000))
                    .filter(|v| *v != i64::MIN)
                    .ok_or_else(|| data_err("timestamp out of range in COPY binary"))?
            };
            // binary COPY fields already carry the *target*
            // kind's wire value (instant µs for TIMESTAMPTZ, wall µs
            // for TIMESTAMP, day count for DATE) — tag by def so the
            // ingest assignment cast stays the identity.
            Ok(if def.is_timestamptz() {
                RawScalar::TimestampTz(ns)
            } else if def.is_date() && !def.is_time() {
                RawScalar::Date(ns)
            } else {
                RawScalar::Timestamp(ns)
            })
        }
        ColumnType::Symbol => {
            if bytes.contains(&0) {
                return Err(data_err("invalid NUL byte in COPY binary data"));
            }
            let s = std::str::from_utf8(bytes).map_err(|_| utf8_err())?;
            Ok(RawScalar::Text(s))
        }
        ColumnType::Numeric => {
            let d = Decimal::from_pg_binary(bytes).map_err(|e| {
                data_err(format!(
                    "invalid binary numeric for column {:?}: {e}",
                    def.name
                ))
            })?;
            Ok(RawScalar::Numeric(d))
        }
        ColumnType::Uuid => {
            let u = crate::uuid::Uuid::from_binary(bytes)
                .and_then(|u| u.checked())
                .map_err(|_| data_err(format!("invalid binary uuid for column {:?}", def.name)))?;
            Ok(RawScalar::Uuid(u))
        }
    }
}

impl BinaryParser {
    fn feed(&mut self, data: &[u8], state: &mut CopyInState) -> Result<(), ErrorInfo> {
        if self.finished {
            // PostgreSQL appends a 4-byte -1 file trailer after the
            // 2-byte row terminator; accept it (possibly split across
            // CopyData messages), but nothing beyond it.
            let total = self.trailer_bytes as usize + data.len();
            return if total <= 4 && data.iter().all(|&b| b == 0xFF) {
                self.trailer_bytes = total as u8;
                Ok(())
            } else {
                Err(after_eof_err())
            };
        }
        self.buffer.extend_from_slice(data);
        let mut pos = 0usize;
        let mut spans: Vec<Option<(usize, usize)>> = Vec::new();
        let mut fields: Vec<RawScalar<'_>> = Vec::new();
        loop {
            if !self.header_parsed {
                let avail = self.buffer.len() - pos;
                if avail < BINARY_HEADER.len() + 8 {
                    break;
                }
                if &self.buffer[pos..pos + BINARY_HEADER.len()] != BINARY_HEADER {
                    self.buffer.drain(..pos);
                    return Err(data_err("invalid COPY binary header"));
                }
                let base = pos + BINARY_HEADER.len();
                let ext_len = i32::from_be_bytes([
                    self.buffer[base + 4],
                    self.buffer[base + 5],
                    self.buffer[base + 6],
                    self.buffer[base + 7],
                ]);
                if ext_len < 0 {
                    self.buffer.drain(..pos);
                    return Err(data_err("invalid COPY binary header extension length"));
                }
                let total = BINARY_HEADER.len() + 8 + ext_len as usize;
                if total > MAX_INCOMPLETE_COPY_BYTES {
                    self.buffer.drain(..pos);
                    return Err(copy_too_large_err("binary header"));
                }
                if avail < total {
                    break;
                }
                pos += total;
                self.header_parsed = true;
                continue;
            }
            if self.buffer.len() - pos < 2 {
                break;
            }
            // A binary header may only appear at the very start of
            // the stream. A repeated header at a row boundary is a
            // protocol violation, not a row with 20551 fields (and
            // a split-across-CopyData prefix simply waits for the
            // rest of the row/header to arrive).
            {
                let remaining = &self.buffer[pos..];
                if remaining.len() >= BINARY_HEADER.len() && remaining.starts_with(BINARY_HEADER) {
                    self.buffer.drain(..pos);
                    return Err(proto_err("unexpected COPY binary header mid-stream"));
                }
                if remaining.len() < BINARY_HEADER.len()
                    && remaining.len() >= 2
                    && BINARY_HEADER.starts_with(remaining)
                {
                    break;
                }
            }
            let nfields = i16::from_be_bytes([self.buffer[pos], self.buffer[pos + 1]]);
            if nfields == -1 {
                self.finished = true;
                // PostgreSQL's optional 4-byte -1 file trailer may
                // follow in this same chunk; anything past it (e.g. a
                // whole second header+rows+trailer in one CopyData)
                // is data after EOF — never silent data loss.
                let extra = &self.buffer[pos + 2..];
                let ok = extra.len() <= 4 && extra.iter().all(|&b| b == 0xFF);
                self.trailer_bytes = extra.len() as u8;
                self.buffer.clear();
                return if ok { Ok(()) } else { Err(after_eof_err()) };
            }
            if nfields < 0 {
                self.buffer.drain(..pos);
                return Err(data_err("invalid field count in COPY binary"));
            }
            // Binary has no physical lines; report the 1-based row index.
            state.line_no += 1;
            if nfields as usize > state.target_defs.len() {
                self.buffer.drain(..pos);
                return Err(data_err(
                    "extra data after last expected column in COPY binary",
                ));
            }
            // Scan the row without consuming.
            let mut offset = pos + 2;
            let mut complete = true;
            spans.clear();
            for _ in 0..nfields {
                if self.buffer.len() < offset + 4 {
                    complete = false;
                    break;
                }
                let flen = i32::from_be_bytes([
                    self.buffer[offset],
                    self.buffer[offset + 1],
                    self.buffer[offset + 2],
                    self.buffer[offset + 3],
                ]);
                offset += 4;
                if flen == -1 {
                    spans.push(None);
                } else if flen < 0 {
                    self.buffer.drain(..pos);
                    return Err(data_err("invalid field length in COPY binary"));
                } else {
                    let flen = flen as usize;
                    if flen > MAX_INCOMPLETE_COPY_BYTES {
                        self.buffer.drain(..pos);
                        return Err(copy_too_large_err("binary field"));
                    }
                    if self.buffer.len() < offset + flen {
                        complete = false;
                        break;
                    }
                    spans.push(Some((offset, flen)));
                    offset += flen;
                }
            }
            if !complete {
                break;
            }
            if spans.len() != state.target_defs.len() {
                self.buffer.drain(..pos);
                let msg = if spans.len() < state.target_defs.len() {
                    "missing data for column in COPY binary"
                } else {
                    "extra data after last expected column in COPY binary"
                };
                return Err(data_err(msg));
            }
            fields.clear();
            for (i, span) in spans.iter().enumerate() {
                match span {
                    None => fields.push(RawScalar::Null),
                    Some((start, len)) => {
                        let bytes = &self.buffer[*start..*start + *len];
                        match decode_binary_field(&state.target_defs[i], bytes) {
                            Ok(v) => fields.push(v),
                            Err(e) => {
                                self.buffer.drain(..pos);
                                return Err(located_copy_err(
                                    state,
                                    &e,
                                    Some(&state.target_defs[i].name),
                                    None,
                                ));
                            }
                        }
                    }
                }
            }
            let result = push_row_fields(state, &mut fields);
            pos = offset;
            if let Err(e) = result {
                self.buffer.drain(..pos);
                return Err(e);
            }
        }
        if pos > 0 {
            self.buffer.drain(..pos);
        }
        if self.buffer.len() > MAX_INCOMPLETE_COPY_BYTES {
            self.buffer.clear();
            return Err(copy_too_large_err("binary row"));
        }
        Ok(())
    }

    fn finish(&mut self, state: &mut CopyInState) -> Result<(), ErrorInfo> {
        let _ = state;
        if !self.header_parsed {
            // PostgreSQL reads the 11-byte signature unconditionally
            // (`ReceiveCopyBinaryHeader`): an empty stream is a
            // signature error, not a successful zero-row COPY. A
            // partial signature/flags/length is likewise truncated.
            return Err(data_err(if self.buffer.is_empty() {
                "COPY file signature not recognized"
            } else {
                "truncated COPY binary header"
            }));
        }
        if !self.finished && !self.buffer.is_empty() {
            return Err(data_err("truncated COPY binary row"));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// COPY TO encoding
// ---------------------------------------------------------------------------

fn escape_text_value(out: &mut String, text: &str, delim: char) {
    // PostgreSQL 18.7 `CopyAttributeOutText` (probed on the oracle):
    // `\b \f \n \r \t \v \\` get letter escapes, the delimiter gets a
    // backslash prefix, and every other character — including the
    // remaining ASCII controls — is emitted raw. The letter escapes
    // take precedence over the delimiter rule, so a TAB value is
    // `\t` (backslash + `t`), never backslash + a literal TAB.
    for c in text.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{b}' => out.push_str("\\v"),
            c if c == delim => {
                out.push('\\');
                out.push(c);
            }
            c => out.push(c),
        }
    }
}

fn encode_field_binary(out: &mut Vec<u8>, def: &ColumnDef, value: &Value) {
    // Null sentinels arrive as Value::Null from result rows.
    if matches!(value, Value::Null) {
        out.extend_from_slice(&(-1i32).to_be_bytes());
        return;
    }
    let start = out.len();
    out.extend_from_slice(&0i32.to_be_bytes());
    match def.ty {
        ColumnType::Bool => {
            let b = match value {
                Value::Bool(b) => *b,
                Value::Long(n) => *n != 0,
                _ => false,
            };
            out.push(u8::from(b));
        }
        ColumnType::Short => {
            let n = match value {
                Value::Long(n) => *n as i16,
                Value::Float(f) => (*f).round_ties_even() as i64 as i16,
                Value::Bool(b) => i64::from(*b) as i16,
                _ => 0,
            };
            out.extend_from_slice(&n.to_be_bytes());
        }
        ColumnType::Int => {
            let n = match value {
                Value::Long(n) => *n as i32,
                Value::Float(f) => (*f).round_ties_even() as i64 as i32,
                Value::Bool(b) => i64::from(*b) as i32,
                _ => 0,
            };
            out.extend_from_slice(&n.to_be_bytes());
        }
        ColumnType::Long => {
            let n = match value {
                Value::Long(n) => *n,
                Value::Float(f) => (*f).round_ties_even() as i64,
                Value::Bool(b) => i64::from(*b),
                _ => 0,
            };
            out.extend_from_slice(&n.to_be_bytes());
        }
        ColumnType::Real => {
            let f = match value {
                Value::Float(f) => *f as f32,
                Value::Long(n) => *n as f32,
                _ => 0.0,
            };
            out.extend_from_slice(&f.to_be_bytes());
        }
        ColumnType::Float => {
            let f = match value {
                Value::Float(f) => *f,
                Value::Long(n) => *n as f64,
                _ => 0.0,
            };
            out.extend_from_slice(&f.to_be_bytes());
        }
        ColumnType::Timestamp => {
            // A DATE-typed query result has no storage column type, so it
            // reaches COPY with a TIMESTAMP ColumnDef. PostgreSQL's binary
            // COPY field is the date's signed 4-byte day count; emit that
            // rather than a bogus 8-byte timestamp of zero.
            if let Value::Date(ns) = value {
                out.extend_from_slice(&crate::sql::value::date_to_pg_days(*ns).to_be_bytes());
            } else if def.is_date() {
                // A DATE storage column whose value arrives as a
                // plain timestamp still encodes as the 4-byte day
                // count, exactly like the Value::Date case above.
                let ns = match value {
                    Value::Timestamp(ns) | Value::TimestampTz(ns) => *ns,
                    _ => 0,
                };
                out.extend_from_slice(&crate::sql::value::date_to_pg_days(ns).to_be_bytes());
            } else if def.is_time() {
                // COPY binary TIME: microseconds since midnight.
                let us = match value {
                    Value::Time(ns) => ns.div_euclid(1_000),
                    Value::Timestamp(ns) => ns.div_euclid(1_000),
                    _ => 0,
                };
                out.extend_from_slice(&us.to_be_bytes());
            } else {
                const PG_EPOCH_US: i64 = 946_684_800_000_000;
                let us = match value {
                    Value::Timestamp(ns) | Value::TimestampTz(ns) => {
                        ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US)
                    }
                    _ => 0,
                };
                out.extend_from_slice(&us.to_be_bytes());
            }
        }
        ColumnType::Symbol => {
            if def.typmod == OUT_INTERVAL_TYPMOD {
                if let Value::Interval(iv) = value {
                    // PostgreSQL binary interval: time (µs) i64 BE,
                    // then days i32 BE, then months i32 BE.
                    out.extend_from_slice(&(iv.ns.div_euclid(1_000)).to_be_bytes());
                    out.extend_from_slice(&(iv.days as i32).to_be_bytes());
                    out.extend_from_slice(&(iv.months as i32).to_be_bytes());
                    let len = (out.len() - start - 4) as i32;
                    out[start..start + 4].copy_from_slice(&len.to_be_bytes());
                    return;
                }
            }
            if let Some(text) = value.to_text() {
                out.extend_from_slice(text.as_bytes());
            }
        }
        ColumnType::Numeric => {
            let d = match value {
                Value::Numeric(d) => d.clone(),
                Value::Long(n) => Decimal::from_i64(*n),
                Value::Float(f) => Decimal::from_f64(*f),
                Value::Text(t) => Decimal::parse(t).unwrap_or_else(|_| Decimal::zero(0)),
                _ => Decimal::zero(0),
            };
            out.extend_from_slice(&d.to_pg_binary());
        }
        ColumnType::Uuid => {
            let u = match value {
                Value::Uuid(u) => *u,
                Value::Text(t) => crate::uuid::Uuid::parse(t).unwrap_or(crate::uuid::UUID_NULL),
                _ => crate::uuid::UUID_NULL,
            };
            if u.is_null() {
                // Never emit the all-zero sentinel as a real 16-byte
                // value in binary COPY — it means SQL NULL on this
                // engine, which the wire format encodes as -1.
                out[start..start + 4].copy_from_slice(&(-1i32).to_be_bytes());
                return;
            }
            out.extend_from_slice(u.as_bytes());
        }
    }
    let len = (out.len() - start - 4) as i32;
    out[start..start + 4].copy_from_slice(&len.to_be_bytes());
}

/// Encode all rows; the first returned chunk carries the binary
/// header / CSV header, folded into the first data row. For a zero-row
/// COPY the header is emitted as its own chunk so the stream still
/// carries the framing bytes PostgreSQL sends (see the empty-COPY
/// handling in `pg/mod.rs`, which bypasses pgwire's CopyData row
/// counting to keep the tag at `COPY 0`). Retained as the reference
/// implementation: production COPY TO uses [`encode_copy_out_rs`],
/// and tests assert byte-equality.
#[allow(dead_code)]
pub(crate) fn encode_copy_out(
    spec: &CopySpec,
    defs: &[ColumnDef],
    rows: &[Vec<Value>],
    cancel: Option<&crate::CancelToken>,
) -> Result<Vec<Vec<u8>>, crate::Error> {
    crate::sql::cancel::check_token(cancel)?;
    let mut chunks: Vec<Vec<u8>> = Vec::with_capacity(rows.len() + 1);
    let mut prefix: Vec<u8> = Vec::new();
    match spec.format {
        CopyFormat::Binary => {
            prefix.extend_from_slice(BINARY_HEADER);
            prefix.extend_from_slice(&0i32.to_be_bytes());
            prefix.extend_from_slice(&0i32.to_be_bytes());
        }
        CopyFormat::Text | CopyFormat::Csv => {
            if spec.header {
                prefix.extend_from_slice(encode_header_line(spec, defs).as_bytes());
            }
        }
    }
    for (ri, row) in rows.iter().enumerate() {
        if ri & 4095 == 0 {
            crate::sql::cancel::check_token(cancel)?;
        }
        let mut chunk = Vec::new();
        if !prefix.is_empty() {
            chunk.extend_from_slice(&prefix);
            prefix.clear();
        }
        match spec.format {
            CopyFormat::Binary => {
                chunk.extend_from_slice(&(defs.len() as i16).to_be_bytes());
                for (i, def) in defs.iter().enumerate() {
                    let value = row.get(i).cloned().unwrap_or(Value::Null);
                    encode_field_binary(&mut chunk, def, &value);
                }
            }
            CopyFormat::Text => {
                let mut line = String::new();
                let delim = spec.delimiter.chars().next().unwrap_or('\t');
                for (i, value) in row.iter().enumerate() {
                    if i > 0 {
                        line.push(delim);
                    }
                    match value.to_text() {
                        None => line.push_str(&spec.null_str),
                        Some(text) => escape_text_value(&mut line, &text, delim),
                    }
                }
                line.push('\n');
                chunk.extend_from_slice(line.as_bytes());
            }
            CopyFormat::Csv => {
                let mut line = String::new();
                encode_csv_row(spec, row, &mut line);
                chunk.extend_from_slice(line.as_bytes());
            }
        }
        chunks.push(chunk);
    }
    if !prefix.is_empty() {
        // Zero-row COPY: the header is the whole stream. Keep it so
        // CSV HEADER / binary clients receive PostgreSQL's framing.
        chunks.push(prefix);
    }
    Ok(chunks)
}

/// Borrowed cell text for COPY text/csv output: borrowed for
/// text/symbol columns, owned only where rendering requires it
/// (numbers, timestamps, bools). `None` is a NULL cell.
#[allow(dead_code)] // reference form used by the byte-equality tests
fn cell_text_rs<'a>(col: &'a crate::ResultColumn, i: usize) -> Option<std::borrow::Cow<'a, str>> {
    cell_text_rs_precision(col, i, 6, crate::sql::tz::current_interval_style())
}

/// `cell_text_rs` with an explicit TIMESTAMP precision. 9 digits is
/// opt-in (`SET esuyo_timestamp_precision = 9`) so tick data can be
/// exported without loss; the default 6 matches PostgreSQL drivers.
/// `interval_style` is carried by value (#267): the streaming COPY
/// producer thread does not hold the session context, so INTERVAL
/// cells must never read the TLS style via `Value::to_text`.
fn cell_text_rs_precision<'a>(
    col: &'a crate::ResultColumn,
    i: usize,
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
) -> Option<std::borrow::Cow<'a, str>> {
    if let crate::ResultColumn::Interval(v) = col {
        return v.get(i).copied().flatten().map(|iv| {
            std::borrow::Cow::Owned(crate::sql::tz::format_interval_pg_with(iv, interval_style))
        });
    }
    // Real cells render from the `f32` (shortest round-trip), not the
    // widened f64 expansion the Value route would produce.
    if let crate::ResultColumn::Real(v) = col {
        return v
            .get(i)
            .copied()
            .flatten()
            .map(|x| std::borrow::Cow::Owned(crate::sql::value::format_real(x)));
    }
    if let crate::ResultColumn::Timestamp(v) = col {
        return v.get(i).copied().flatten().map(|ns| {
            std::borrow::Cow::Owned(crate::sql::value::format_timestamp_ns_precision(ns, digits))
        });
    }
    match col.as_text_at(i) {
        Some(Some(s)) => Some(std::borrow::Cow::Borrowed(s)),
        Some(None) => None,
        None => match column_value(col, i) {
            // Defensive: the dedicated Interval column arm above is the
            // only producer today, but a Value::Interval reaching this
            // fallback must still render in the carried style (#267).
            Value::Interval(iv) => Some(std::borrow::Cow::Owned(
                crate::sql::tz::format_interval_pg_with(iv, interval_style),
            )),
            v => v.to_text().map(std::borrow::Cow::Owned),
        },
    }
}

fn encode_field_binary_rs(out: &mut Vec<u8>, def: &ColumnDef, col: &crate::ResultColumn, i: usize) {
    use crate::ResultColumn as RC;
    // Fast paths: column kind matches the target definition (the
    // COPY TO shape). Anything else keeps the exact Value route.
    match (def.ty, col) {
        (ColumnType::Bool, RC::Bool(v)) => {
            match v.get(i).copied().flatten() {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(b) => {
                    out.extend_from_slice(&1i32.to_be_bytes());
                    out.push(u8::from(b));
                }
            }
            return;
        }
        (ColumnType::Long, RC::Long(v)) => {
            match v.get(i).copied().flatten() {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(n) => {
                    out.extend_from_slice(&8i32.to_be_bytes());
                    out.extend_from_slice(&n.to_be_bytes());
                }
            }
            return;
        }
        (ColumnType::Float, RC::Float(v)) => {
            match v.get(i).copied().flatten() {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(f) => {
                    out.extend_from_slice(&8i32.to_be_bytes());
                    out.extend_from_slice(&f.to_be_bytes());
                }
            }
            return;
        }
        (ColumnType::Timestamp, RC::Timestamp(v)) => {
            const PG_EPOCH_US: i64 = 946_684_800_000_000;
            match v.get(i).copied().flatten() {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(ns) => {
                    if def.is_date() {
                        // Binary DATE: 4-byte day count.
                        out.extend_from_slice(&4i32.to_be_bytes());
                        out.extend_from_slice(
                            &crate::sql::value::date_to_pg_days(ns).to_be_bytes(),
                        );
                    } else if def.is_time() {
                        // Binary TIME: µs since midnight, no epoch shift.
                        out.extend_from_slice(&8i32.to_be_bytes());
                        out.extend_from_slice(&(ns.div_euclid(1_000)).to_be_bytes());
                    } else {
                        let us = ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US);
                        out.extend_from_slice(&8i32.to_be_bytes());
                        out.extend_from_slice(&us.to_be_bytes());
                    }
                }
            }
            return;
        }
        (ColumnType::Symbol, RC::Text(_) | RC::Symbol { .. })
            if def.typmod != OUT_INTERVAL_TYPMOD =>
        {
            match col.as_text_at(i) {
                Some(Some(s)) => {
                    out.extend_from_slice(&(s.len() as i32).to_be_bytes());
                    out.extend_from_slice(s.as_bytes());
                }
                _ => out.extend_from_slice(&(-1i32).to_be_bytes()),
            }
            return;
        }
        (ColumnType::Uuid, RC::Uuid(v)) => {
            match v.get(i).copied().flatten() {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(u) => {
                    out.extend_from_slice(&16i32.to_be_bytes());
                    out.extend_from_slice(u.as_bytes());
                }
            }
            return;
        }
        _ => {}
    }
    encode_field_binary(out, def, &column_value(col, i));
}

#[allow(dead_code)] // reference form used by the byte-equality tests
fn encode_csv_row_rs(spec: &CopySpec, rs: &crate::ResultSet, row_idx: usize, out: &mut String) {
    encode_csv_row_rs_precision(
        spec,
        rs,
        row_idx,
        out,
        6,
        crate::sql::tz::current_interval_style(),
    );
}

/// Write one CSV field exactly as PostgreSQL 18.7 does (oracle-probed):
/// quoting is needed for an empty value only when the NULL string is
/// empty, for a value equal to a non-empty NULL string, and for values
/// containing the delimiter, the quote character, LF or CR. Inside a
/// quoted field every quote character AND every escape character is
/// prefixed with the escape character — so with a distinct ESCAPE the
/// quote is escaped (`\'`), never doubled, an escape char before an
/// ordinary char is doubled (`\\`), and when ESCAPE == QUOTE (the
/// default) this degenerates to the familiar quote doubling.
#[inline]
fn encode_csv_field(spec: &CopySpec, text: &str, delim: char, out: &mut String) {
    let quote = spec.quote as char;
    let escape = spec.escape.unwrap_or(spec.quote) as char;
    let needs_quote = (text.is_empty() && spec.null_str.is_empty())
        || (!spec.null_str.is_empty() && text == spec.null_str)
        || text.contains(delim)
        || text.contains(quote)
        || text.contains('\n')
        || text.contains('\r');
    if !needs_quote {
        out.push_str(text);
        return;
    }
    out.push(quote);
    if escape == quote {
        for c in text.chars() {
            if c == quote {
                out.push(quote);
            }
            out.push(c);
        }
    } else {
        for c in text.chars() {
            if c == quote || c == escape {
                out.push(escape);
            }
            out.push(c);
        }
    }
    out.push(quote);
}

fn encode_csv_row_rs_precision(
    spec: &CopySpec,
    rs: &crate::ResultSet,
    row_idx: usize,
    out: &mut String,
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
) {
    let delim = spec.delimiter.chars().next().unwrap_or(',');
    for (i, col) in rs.columns.iter().enumerate() {
        if i > 0 {
            out.push(delim);
        }
        match cell_text_rs_precision(col, row_idx, digits, interval_style) {
            None => out.push_str(&spec.null_str),
            Some(text) => encode_csv_field(spec, &text, delim, out),
        }
    }
    out.push('\n');
}

/// [`encode_copy_out`] over a [`crate::ResultSet`]: identical bytes,
/// but text/symbol cells encode from borrowed dictionary text
/// instead of materialising every row as `Vec<Value>` first.
#[allow(dead_code)] // reference form used by the byte-equality tests
pub(crate) fn encode_copy_out_rs(
    spec: &CopySpec,
    defs: &[ColumnDef],
    rs: &crate::ResultSet,
    cancel: Option<&crate::CancelToken>,
) -> Result<Vec<Vec<u8>>, crate::Error> {
    encode_copy_out_rs_precision(
        spec,
        defs,
        rs,
        cancel,
        6,
        crate::sql::tz::current_interval_style(),
    )
}

/// `fmt::Write` sink that appends straight into a byte buffer. Lets the
/// shortest-round-trip float and calendar timestamp formatters write into
/// the CopyData buffer without allocating a `String` per cell.
struct BytesWriter<'a>(&'a mut Vec<u8>);

impl std::fmt::Write for BytesWriter<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

fn push_char_bytes(out: &mut Vec<u8>, c: char) {
    let mut buf = [0u8; 4];
    out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
}

/// Byte-buffer twin of [`escape_text_value`] (same escaping rules).
fn escape_text_bytes(out: &mut Vec<u8>, text: &str, delim: char) {
    for c in text.chars() {
        match c {
            '\\' => out.extend_from_slice(b"\\\\"),
            '\u{8}' => out.extend_from_slice(b"\\b"),
            '\u{c}' => out.extend_from_slice(b"\\f"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            '\u{b}' => out.extend_from_slice(b"\\v"),
            c if c == delim => {
                out.push(b'\\');
                push_char_bytes(out, c);
            }
            c => push_char_bytes(out, c),
        }
    }
}

fn write_null_or_i64(out: &mut Vec<u8>, spec: &CopySpec, v: Option<i64>) {
    use std::fmt::Write as _;
    match v {
        Some(n) => {
            let mut w = BytesWriter(out);
            let _ = write!(w, "{n}");
        }
        None => out.extend_from_slice(spec.null_str.as_bytes()),
    }
}

/// Write one text-format cell into `out`, byte-identical to
/// `cell_text_rs_precision` + `escape_text_value` but with no per-cell
/// `String` allocation for numbers and timestamps.
fn write_text_cell_bytes(
    out: &mut Vec<u8>,
    spec: &CopySpec,
    col: &crate::ResultColumn,
    i: usize,
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
) {
    use crate::ResultColumn as RC;
    use std::fmt::Write as _;
    let delim = spec.delimiter.chars().next().unwrap_or('\t');
    let null = |out: &mut Vec<u8>| out.extend_from_slice(spec.null_str.as_bytes());
    match col {
        RC::Bool(v) => match v.get(i) {
            Some(Some(b)) => out.extend_from_slice(if *b { b"t" } else { b"f" }),
            _ => null(out),
        },
        RC::Short(v) => write_null_or_i64(out, spec, v.get(i).and_then(|o| o.map(i64::from))),
        RC::Int(v) => write_null_or_i64(out, spec, v.get(i).and_then(|o| o.map(i64::from))),
        RC::Long(v) => write_null_or_i64(out, spec, v.get(i).copied().flatten()),
        RC::Real(v) => match v.get(i).copied().flatten() {
            Some(x) => {
                let mut w = BytesWriter(out);
                let _ = crate::sql::value::write_real(x, &mut w);
            }
            None => null(out),
        },
        RC::Float(v) => match v.get(i).copied().flatten() {
            // `Value::to_text` maps a NaN float to NULL; keep that exact
            // behaviour (the reference `cell_text_rs_precision` routes
            // f64 through `to_text`), unlike `format_float` which spells
            // NaN out. `real` (f32) is special-cased there and does print
            // "NaN", so the Real arm above stays as-is.
            Some(x) if x.is_nan() => null(out),
            Some(x) => {
                let mut w = BytesWriter(out);
                let _ = crate::sql::value::write_float(x, &mut w);
            }
            None => null(out),
        },
        RC::Timestamp(v) => match v.get(i).copied().flatten() {
            Some(ns) => {
                let mut w = BytesWriter(out);
                let _ = crate::sql::value::write_timestamp_ns_precision(ns, digits, &mut w);
            }
            None => null(out),
        },
        RC::Date(v) => match v.get(i).copied().flatten() {
            Some(ns) => {
                let mut w = BytesWriter(out);
                let _ = write!(w, "{}", crate::sql::value::format_date_ns(ns));
            }
            None => null(out),
        },
        RC::Text(_) | RC::Symbol { .. } => match col.as_text_at(i) {
            Some(Some(s)) => escape_text_bytes(out, s, delim),
            _ => null(out),
        },
        // Rare kinds (NUMERIC/UUID) keep the original allocating route;
        // they are formatted identically and never appear in the hot
        // bulk-export shapes.
        _ => match cell_text_rs_precision(col, i, digits, interval_style) {
            Some(text) => {
                let text: &str = &text;
                escape_text_bytes(out, text, delim);
            }
            None => null(out),
        },
    }
}

/// Parallel, columnar COPY OUT encoder. Encodes disjoint row ranges on
/// the rayon pool, one CopyData payload per row (unchanged framing and
/// row-count tag), and concatenates the groups in scan order so the byte
/// stream is identical to the serial encoder.
fn encode_copy_out_rs_bulk(
    spec: &CopySpec,
    defs: &[ColumnDef],
    rs: &crate::ResultSet,
    cancel: Option<&crate::CancelToken>,
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
    prefix: Vec<u8>,
) -> Result<Vec<Vec<u8>>, crate::Error> {
    use rayon::prelude::*;
    const JOB_ROWS: usize = 4096;
    let nrows = rs.row_count();
    let jobs: Vec<(usize, usize)> = (0..nrows)
        .step_by(JOB_ROWS)
        .map(|s| (s, (s + JOB_ROWS).min(nrows)))
        .collect();
    // Formatting reads session state (zone, datestyle/intervalstyle
    // rendering) that pool workers do not inherit (#252): capture
    // once on this thread, re-enter per 4096-row job.
    let stmt_ctx = crate::sql::stmt_context::StmtContext::capture();
    let groups: Vec<std::result::Result<Vec<Vec<u8>>, crate::Error>> = jobs
        .par_iter()
        .map(|&(start, end)| {
            let _ctx_guard = stmt_ctx.enter();
            crate::sql::cancel::check_token(cancel)?;
            let mut rows: Vec<Vec<u8>> = Vec::with_capacity(end - start);
            for ri in start..end {
                if (ri - start) & 1023 == 0 {
                    crate::sql::cancel::check_token(cancel)?;
                }
                let mut chunk = Vec::with_capacity(96);
                match spec.format {
                    CopyFormat::Binary => {
                        chunk.extend_from_slice(&(defs.len() as i16).to_be_bytes());
                        for (ci, def) in defs.iter().enumerate() {
                            match rs.columns.get(ci) {
                                Some(col) => encode_field_binary_rs(&mut chunk, def, col, ri),
                                None => encode_field_binary(&mut chunk, def, &Value::Null),
                            }
                        }
                    }
                    CopyFormat::Text => {
                        let delim = spec.delimiter.chars().next().unwrap_or('\t');
                        for (ci, col) in rs.columns.iter().enumerate() {
                            if ci > 0 {
                                push_char_bytes(&mut chunk, delim);
                            }
                            write_text_cell_bytes(
                                &mut chunk,
                                spec,
                                col,
                                ri,
                                digits,
                                interval_style,
                            );
                        }
                        chunk.push(b'\n');
                    }
                    CopyFormat::Csv => {
                        let mut line = String::with_capacity(96);
                        encode_csv_row_rs_precision(
                            spec,
                            rs,
                            ri,
                            &mut line,
                            digits,
                            interval_style,
                        );
                        chunk.extend_from_slice(line.as_bytes());
                    }
                }
                rows.push(chunk);
            }
            Ok(rows)
        })
        .collect();
    let mut chunks: Vec<Vec<u8>> = Vec::with_capacity(nrows + 1);
    for group in groups {
        chunks.extend(group?);
    }
    if !prefix.is_empty() {
        if chunks.is_empty() {
            chunks.push(prefix);
        } else {
            let mut first = prefix;
            first.extend_from_slice(&chunks[0]);
            chunks[0] = first;
        }
    }
    Ok(chunks)
}

/// [`encode_copy_out_rs`] with an explicit TIMESTAMP text precision
/// and intervalstyle (#267: style is explicit so no encoder thread —
/// serial, rayon bulk, or streaming producer — reads TLS session
/// state for INTERVAL cells; BINARY is style-free 16-byte fields).
pub(crate) fn encode_copy_out_rs_precision(
    spec: &CopySpec,
    defs: &[ColumnDef],
    rs: &crate::ResultSet,
    cancel: Option<&crate::CancelToken>,
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
) -> Result<Vec<Vec<u8>>, crate::Error> {
    crate::sql::cancel::check_token(cancel)?;
    let nrows = rs.row_count();
    let mut chunks: Vec<Vec<u8>> = Vec::with_capacity(nrows + 1);
    let mut prefix: Vec<u8> = Vec::new();
    match spec.format {
        CopyFormat::Binary => {
            prefix.extend_from_slice(BINARY_HEADER);
            prefix.extend_from_slice(&0i32.to_be_bytes());
            prefix.extend_from_slice(&0i32.to_be_bytes());
        }
        CopyFormat::Text | CopyFormat::Csv => {
            if spec.header {
                prefix.extend_from_slice(encode_header_line(spec, defs).as_bytes());
            }
        }
    }
    // Large finite COPY (e.g. 10M rows) goes through the parallel
    // columnar encoder; small results keep the original serial loop.
    if nrows >= 8192 {
        return encode_copy_out_rs_bulk(spec, defs, rs, cancel, digits, interval_style, prefix);
    }
    for ri in 0..nrows {
        if ri & 4095 == 0 {
            crate::sql::cancel::check_token(cancel)?;
        }
        let mut chunk = Vec::new();
        if !prefix.is_empty() {
            chunk.extend_from_slice(&prefix);
            prefix.clear();
        }
        match spec.format {
            CopyFormat::Binary => {
                chunk.extend_from_slice(&(defs.len() as i16).to_be_bytes());
                for (i, def) in defs.iter().enumerate() {
                    match rs.columns.get(i) {
                        Some(col) => encode_field_binary_rs(&mut chunk, def, col, ri),
                        None => encode_field_binary(&mut chunk, def, &Value::Null),
                    }
                }
            }
            CopyFormat::Text => {
                let mut line = String::new();
                let delim = spec.delimiter.chars().next().unwrap_or('\t');
                for (i, col) in rs.columns.iter().enumerate() {
                    if i > 0 {
                        line.push(delim);
                    }
                    match cell_text_rs_precision(col, ri, digits, interval_style) {
                        None => line.push_str(&spec.null_str),
                        Some(text) => escape_text_value(&mut line, &text, delim),
                    }
                }
                line.push('\n');
                chunk.extend_from_slice(line.as_bytes());
            }
            CopyFormat::Csv => {
                let mut line = String::new();
                encode_csv_row_rs_precision(spec, rs, ri, &mut line, digits, interval_style);
                chunk.extend_from_slice(line.as_bytes());
            }
        }
        chunks.push(chunk);
    }
    if !prefix.is_empty() {
        // Zero-row COPY: emit the header on its own so the stream has
        // PostgreSQL's framing bytes. The empty-COPY path in pg/mod.rs
        // writes the response itself so pgwire cannot count it as a row.
        chunks.push(prefix);
    }
    Ok(chunks)
}

/// Header payload for a COPY OUT stream: the binary file header, or
/// the text/CSV header line when `HEADER` was requested. The streaming
/// path creates this once and folds it into the first row chunk (or
/// sends it alone for a zero-row COPY), exactly like
/// [`encode_copy_out_rs`].
pub(crate) fn copy_out_initial_prefix(spec: &CopySpec, defs: &[ColumnDef]) -> Vec<u8> {
    let mut prefix: Vec<u8> = Vec::new();
    match spec.format {
        CopyFormat::Binary => {
            prefix.extend_from_slice(BINARY_HEADER);
            prefix.extend_from_slice(&0i32.to_be_bytes());
            prefix.extend_from_slice(&0i32.to_be_bytes());
        }
        CopyFormat::Text | CopyFormat::Csv => {
            if spec.header {
                prefix.extend_from_slice(encode_header_line(spec, defs).as_bytes());
            }
        }
    }
    prefix
}

/// Stream counterpart of [`encode_copy_out_rs`]: encode one bounded
/// chunk `ResultSet` into one CopyData payload per row. `prefix` is
/// carried across calls and moved into the first emitted row chunk.
/// The per-row match arms are deliberately identical to the
/// materialised encoder; tests assert byte equality for every format
/// and column type.
#[allow(dead_code)] // reference form used by the byte-equality tests
pub(crate) fn encode_copy_out_stream_chunk(
    spec: &CopySpec,
    defs: &[ColumnDef],
    rs: &crate::ResultSet,
    prefix: &mut Vec<u8>,
    cancel: Option<&crate::CancelToken>,
) -> Result<Vec<Vec<u8>>, crate::Error> {
    encode_copy_out_stream_chunk_precision(
        spec,
        defs,
        rs,
        prefix,
        cancel,
        6,
        crate::sql::tz::current_interval_style(),
    )
}

/// [`encode_copy_out_stream_chunk`] with an explicit TIMESTAMP
/// precision and intervalstyle (#267).
pub(crate) fn encode_copy_out_stream_chunk_precision(
    spec: &CopySpec,
    defs: &[ColumnDef],
    rs: &crate::ResultSet,
    prefix: &mut Vec<u8>,
    cancel: Option<&crate::CancelToken>,
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
) -> Result<Vec<Vec<u8>>, crate::Error> {
    crate::sql::cancel::check_token(cancel)?;
    let nrows = rs.row_count();
    let mut chunks: Vec<Vec<u8>> = Vec::with_capacity(nrows + 1);
    for ri in 0..nrows {
        if ri & 4095 == 0 {
            crate::sql::cancel::check_token(cancel)?;
        }
        let mut chunk = Vec::new();
        if !prefix.is_empty() {
            chunk.append(prefix);
        }
        match spec.format {
            CopyFormat::Binary => {
                chunk.extend_from_slice(&(defs.len() as i16).to_be_bytes());
                for (i, def) in defs.iter().enumerate() {
                    match rs.columns.get(i) {
                        Some(col) => encode_field_binary_rs(&mut chunk, def, col, ri),
                        None => encode_field_binary(&mut chunk, def, &Value::Null),
                    }
                }
            }
            CopyFormat::Text => {
                let mut line = String::new();
                let delim = spec.delimiter.chars().next().unwrap_or('\t');
                for (i, col) in rs.columns.iter().enumerate() {
                    if i > 0 {
                        line.push(delim);
                    }
                    match cell_text_rs_precision(col, ri, digits, interval_style) {
                        None => line.push_str(&spec.null_str),
                        Some(text) => escape_text_value(&mut line, &text, delim),
                    }
                }
                line.push('\n');
                chunk.extend_from_slice(line.as_bytes());
            }
            CopyFormat::Csv => {
                let mut line = String::new();
                encode_csv_row_rs_precision(spec, rs, ri, &mut line, digits, interval_style);
                chunk.extend_from_slice(line.as_bytes());
            }
        }
        chunks.push(chunk);
    }
    Ok(chunks)
}

/// The COPY header line. PostgreSQL encodes header names with the
/// same format as data rows (CSV names are CSV-quoted/escaped,
/// oracle-probed: a column named `a,b` dumps as `"a,b"` under CSV),
/// so the CSV header never goes through the text escaper.
fn encode_header_line(spec: &CopySpec, defs: &[ColumnDef]) -> String {
    let mut line = String::new();
    if spec.format == CopyFormat::Csv {
        let delim = spec.delimiter.chars().next().unwrap_or(',');
        for (i, def) in defs.iter().enumerate() {
            if i > 0 {
                line.push(delim);
            }
            encode_csv_field(spec, &def.name, delim, &mut line);
        }
        line.push('\n');
    } else {
        let names: Vec<String> = defs.iter().map(|d| d.name.clone()).collect();
        encode_text_row(
            spec,
            &names.iter().map(|n| Some(n.clone())).collect::<Vec<_>>(),
            &mut line,
        );
    }
    line
}

fn encode_text_row(spec: &CopySpec, fields: &[Option<String>], out: &mut String) {
    let delim = spec.delimiter.chars().next().unwrap_or('\t');
    for (i, field) in fields.iter().enumerate() {
        if i > 0 {
            out.push(delim);
        }
        match field {
            None => out.push_str(&spec.null_str),
            Some(text) => escape_text_value(out, text, delim),
        }
    }
    out.push('\n');
}

#[allow(dead_code)] // only called by `encode_copy_out` (reference/tests)
fn encode_csv_row(spec: &CopySpec, row: &[Value], out: &mut String) {
    let delim = spec.delimiter.chars().next().unwrap_or(',');
    for (i, value) in row.iter().enumerate() {
        if i > 0 {
            out.push(delim);
        }
        match value.to_text() {
            None => out.push_str(&spec.null_str),
            Some(text) => encode_csv_field(spec, &text, delim, out),
        }
    }
    out.push('\n');
}

// ---------------------------------------------------------------------------
// Tests (Phase 7b): deterministic parser cases + seeded fuzz (no panics
// from network input; committed-row accounting must always match the
// engine's visible row count).
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::exec::{resolve_target_indexes, PartitionedColumns};
    use crate::Engine;

    #[test]
    fn parse_server_side_file_forms() {
        let s = parse_copy_spec("COPY t FROM '/srv/copy/a.csv' WITH (FORMAT csv, HEADER match)")
            .expect("from file");
        assert_eq!(s.direction, CopyDirection::In);
        assert_eq!(s.file_path.as_deref(), Some("/srv/copy/a.csv"));
        assert_eq!(s.format, CopyFormat::Csv);
        assert!(s.header_match);

        let s = parse_copy_spec(
            "COPY t (ts, sym) TO 'rel/out.csv' WITH (FORMAT binary, OVERWRITE = true)",
        )
        .expect("to file");
        assert_eq!(s.direction, CopyDirection::Out);
        assert_eq!(s.file_path.as_deref(), Some("rel/out.csv"));
        assert_eq!(s.format, CopyFormat::Binary);
        assert!(s.overwrite);
        assert_eq!(s.columns.as_deref().map(|c| c.len()), Some(2));

        let s =
            parse_copy_spec("COPY (SELECT * FROM t) TO '/srv/copy/q.csv'").expect("query to file");
        assert!(s.query.is_some());
        assert_eq!(s.file_path.as_deref(), Some("/srv/copy/q.csv"));

        // OVERWRITE is refused where it has no meaning.
        for bad in [
            "COPY t FROM STDIN WITH (OVERWRITE)",
            "COPY t TO STDOUT WITH (OVERWRITE)",
            "COPY t FROM '/srv/copy/a.csv' WITH (OVERWRITE)",
            "COPY (SELECT * FROM t) FROM '/srv/copy/a.csv'",
            "COPY t TO '/srv/copy/a.csv' WITH (SUBSCRIBE)",
        ] {
            assert!(parse_copy_spec(bad).is_err(), "accepted {bad}");
        }
        // STDIN/STDOUT still parse with the new fields defaulted.
        let s = parse_copy_spec("COPY t FROM STDIN").expect("stdin");
        assert!(s.file_path.is_none() && !s.overwrite);
    }

    #[test]
    fn parse_real_client_copy_option_spellings() {
        // PostgreSQL 9.0+ accepts a parenthesised option list with or
        // without WITH, for both COPY TO and COPY FROM. asyncpg emits a
        // quoted value (`FORMAT 'csv'`); psycopg and psql emit the bare
        // `FORMAT csv` / legacy `WITH CSV HEADER` spellings.
        for sql in [
            "COPY (SELECT 1 AS a) TO STDOUT (FORMAT csv, HEADER true)",
            "COPY (SELECT 1 AS a) TO STDOUT WITH (FORMAT csv, HEADER true)",
            "COPY (SELECT 1 AS a) TO STDOUT WITH CSV HEADER",
            "COPY (SELECT 1 AS a) TO STDOUT (FORMAT 'csv', HEADER true)",
        ] {
            let s = parse_copy_spec(sql).unwrap_or_else(|e| panic!("{sql}: {}", e.message));
            assert_eq!(s.direction, CopyDirection::Out, "{sql}");
            assert!(s.query.is_some(), "{sql}");
            assert_eq!(s.format, CopyFormat::Csv, "{sql}");
            assert!(s.header, "{sql}");
        }
        for sql in [
            "COPY t FROM STDIN (FORMAT csv)",
            "COPY t FROM STDIN WITH (FORMAT csv)",
            "COPY t FROM STDIN WITH CSV HEADER",
            "COPY t FROM STDIN (FORMAT 'csv', HEADER true)",
        ] {
            let s = parse_copy_spec(sql).unwrap_or_else(|e| panic!("{sql}: {}", e.message));
            assert_eq!(s.direction, CopyDirection::In, "{sql}");
            assert_eq!(s.format, CopyFormat::Csv, "{sql}");
        }
        // Quoted text and binary values are accepted too.
        assert_eq!(
            parse_copy_spec("COPY (SELECT 1) TO STDOUT (FORMAT 'text')")
                .expect("text")
                .format,
            CopyFormat::Text
        );
        assert_eq!(
            parse_copy_spec("COPY t FROM STDIN (FORMAT 'binary')")
                .expect("binary")
                .format,
            CopyFormat::Binary
        );
        // A genuinely unknown format is still rejected.
        assert!(parse_copy_spec("COPY t FROM STDIN (FORMAT 'bogus')").is_err());
    }

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            // xorshift64*
            let mut x = self.0;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.0 = x;
            x.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % (n.max(1) as u64)) as usize
        }
        fn chance(&mut self, pct: u64) -> bool {
            self.next() % 100 < pct
        }
    }

    fn make_state(engine: Arc<Engine>, sql: &str, chunk_rows: usize) -> CopyInState {
        let spec = parse_copy_spec(sql).unwrap_or_else(|e| panic!("spec {sql:?}: {}", e.message));
        let handle = engine.lookup_table(&spec.table).expect("table");
        let schema = handle.schema().to_vec();
        let target_indexes =
            resolve_target_indexes(&schema, spec.columns.as_deref()).expect("cols");
        let target_defs: Vec<ColumnDef> =
            target_indexes.iter().map(|&i| schema[i].clone()).collect();
        let designated = handle.designated_ts_index();
        let mut builder =
            PartitionedColumns::new_with_sequences(schema, &target_indexes, designated, None);
        let dict = engine.symbol_snapshot();
        builder
            .attach_enforcement(&engine, &handle, &dict, crate::sql::exec::wall_now_ns())
            .expect("attach enforcement");
        CopyInState::new(
            engine,
            spec,
            handle,
            target_defs,
            builder,
            chunk_rows,
            Arc::new(crate::CancelToken::new()),
            None,
            None,
            None,
        )
        .expect("copy state")
    }

    fn row_count(engine: &Engine, table: &str) -> i64 {
        match engine
            .execute(&format!("SELECT COUNT(*) FROM {table}"))
            .expect("count")
        {
            crate::QueryResult::Rows(rs) => {
                let rows = rs.to_text_rows();
                rows[0][0].as_deref().unwrap_or("0").parse().unwrap_or(0)
            }
            other => panic!("count: {other:?}"),
        }
    }

    fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
        match engine.execute(sql).expect("select") {
            crate::QueryResult::Rows(rs) => rs.to_text_rows(),
            other => panic!("select: {other:?}"),
        }
    }

    fn fuzz_engine() -> Arc<Engine> {
        let engine = Arc::new(Engine::in_memory());
        engine
            .execute("CREATE TABLE fuzz_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            .expect("create fuzz_t");
        engine
    }

    #[test]
    fn incomplete_copy_rows_are_bounded() {
        // Regression: an authenticated COPY client could grow the
        // text pending line / CSV field without bound by never ending
        // the row, or make the binary parser wait for an absurd
        // declared header extension. Each incomplete accumulation has
        // a hard bound and errors instead of growing forever.
        let engine = fuzz_engine();
        let mib = vec![b'a'; 1024 * 1024];

        let mut text = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
        for _ in 0..17 {
            text.feed(&engine, &mib);
            if text.error.is_some() {
                break;
            }
        }
        let err = text.error.as_ref().expect("oversized text line must error");
        assert_eq!(err.code, "22P02", "{err:?}");
        assert!(err.message.contains("exceeds"), "{err:?}");

        let mut csv = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
            100,
        );
        csv.feed(&engine, b"\"");
        for _ in 0..17 {
            csv.feed(&engine, &mib);
            if csv.error.is_some() {
                break;
            }
        }
        let err = csv.error.as_ref().expect("oversized csv field must error");
        assert_eq!(err.code, "22P02", "{err:?}");
        assert!(err.message.contains("exceeds"), "{err:?}");

        let mut binary = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT binary)",
            100,
        );
        let mut header = BINARY_HEADER.to_vec();
        header.extend_from_slice(&0i32.to_be_bytes());
        header.extend_from_slice(&i32::MAX.to_be_bytes());
        binary.feed(&engine, &header);
        let err = binary
            .error
            .as_ref()
            .expect("absurd binary header extension must error immediately");
        assert_eq!(err.code, "22P02", "{err:?}");
        assert!(err.message.contains("exceeds"), "{err:?}");
    }

    fn structured_payload(rng: &mut Rng, format: CopyFormat, rows: usize) -> Vec<u8> {
        let mut out: Vec<u8> = Vec::new();
        if format == CopyFormat::Binary {
            out.extend_from_slice(BINARY_HEADER);
            out.extend_from_slice(&0i32.to_be_bytes());
            out.extend_from_slice(&0i32.to_be_bytes());
        }
        for i in 0..rows {
            let ts = format!("2026-12-11 10:{:02}:{:02}", (i / 60) % 60, i % 60);
            let sym = ["AAPL", "MSFT", "GOOG"][i % 3];
            match format {
                CopyFormat::Text => {
                    out.extend_from_slice(
                        format!("{ts}\t{sym}\t{}.25\t{}\n", 100 + i, i).as_bytes(),
                    );
                }
                CopyFormat::Csv => {
                    if rng.chance(30) {
                        out.extend_from_slice(
                            format!("{ts},\"{sym}\",\"{}.25\",{}\r\n", 100 + i, i).as_bytes(),
                        );
                    } else {
                        out.extend_from_slice(
                            format!("{ts},{sym},{}.25,{}\n", 100 + i, i).as_bytes(),
                        );
                    }
                }
                CopyFormat::Binary => {
                    let us: i64 = 850_298_400_000_000 + i as i64 * 1_000_000;
                    out.extend_from_slice(&4i16.to_be_bytes());
                    out.extend_from_slice(&8i32.to_be_bytes());
                    out.extend_from_slice(&us.to_be_bytes());
                    out.extend_from_slice(&(sym.len() as i32).to_be_bytes());
                    out.extend_from_slice(sym.as_bytes());
                    out.extend_from_slice(&8i32.to_be_bytes());
                    out.extend_from_slice(&(100.0 + i as f64).to_be_bytes());
                    out.extend_from_slice(&8i32.to_be_bytes());
                    out.extend_from_slice(&(i as i64).to_be_bytes());
                }
            }
        }
        if format == CopyFormat::Binary {
            out.extend_from_slice(&(-1i16).to_be_bytes());
        }
        out
    }

    fn mutate(rng: &mut Rng, data: &mut Vec<u8>) {
        const ALPHABET: &[u8] = b"0123456789-:,\"\t\n\r\\N.xZ \xff\x00\xfe";
        let n = rng.below(6);
        for _ in 0..n {
            if data.is_empty() {
                data.push(ALPHABET[rng.below(ALPHABET.len())]);
                continue;
            }
            match rng.below(4) {
                0 => {
                    let i = rng.below(data.len());
                    data[i] = ALPHABET[rng.below(ALPHABET.len())];
                }
                1 => data.truncate(rng.below(data.len() + 1)),
                2 => {
                    let i = rng.below(data.len());
                    data.insert(i, ALPHABET[rng.below(ALPHABET.len())]);
                }
                _ => {
                    let i = rng.below(data.len());
                    data.remove(i);
                }
            }
        }
    }

    #[test]
    fn fuzz_parsers_no_panic_and_counts_match() {
        let engine = fuzz_engine();
        let mut rng = Rng(0x8537_7B7B_1234_5678);
        let mut committed_total: i64 = 0;
        let specs = [
            ("COPY fuzz_t FROM STDIN", CopyFormat::Text),
            ("COPY fuzz_t FROM STDIN WITH (FORMAT csv)", CopyFormat::Csv),
            (
                "COPY fuzz_t FROM STDIN WITH (FORMAT binary)",
                CopyFormat::Binary,
            ),
            (
                "COPY fuzz_t FROM STDIN WITH (FORMAT csv, HEADER true)",
                CopyFormat::Csv,
            ),
        ];
        let per_format = 6_000usize;
        for (spec_sql, format) in specs {
            for _ in 0..per_format {
                let mode = rng.below(3);
                let rows = rng.below(6);
                let mut payload = if mode == 0 {
                    const ALPHABET: &[u8] = b"0123456789-:,\"\t\n\r\\N.xZ \xff\x00";
                    (0..rng.below(160))
                        .map(|_| ALPHABET[rng.below(ALPHABET.len())])
                        .collect::<Vec<u8>>()
                } else {
                    structured_payload(&mut rng, format, rows)
                };
                if mode == 2 {
                    mutate(&mut rng, &mut payload);
                }
                let mut state = make_state(engine.clone(), spec_sql, 2);
                // Random chunk boundaries.
                let mut chunks: Vec<&[u8]> = Vec::new();
                let mut pos = 0usize;
                while pos < payload.len() {
                    let take = (rng.below(17) + 1).min(payload.len() - pos);
                    chunks.push(&payload[pos..pos + take]);
                    pos += take;
                }
                if chunks.is_empty() {
                    state.feed(&engine, &[]);
                }
                for c in chunks {
                    state.feed(&engine, c);
                }
                let committed = state.finish(&engine);
                committed_total += committed as i64;
                assert_eq!(
                    row_count(&engine, "fuzz_t"),
                    committed_total,
                    "row accounting drift after {spec_sql} payload={payload:?}"
                );
                if mode == 1 && state.error.is_none() {
                    // Clean structured payloads under specs without a
                    // HEADER expectation must land exactly.
                    if !spec_sql.contains("HEADER") {
                        assert_eq!(committed, rows as u64, "clean {format:?} payload");
                    }
                }
            }
        }
    }

    #[test]
    fn fuzz_spec_parser_no_panic() {
        let mut rng = Rng(0xC0FF_EE12_3456_789A);
        const BASE: &str =
            "COPY fuzz_t (ts, sym) FROM STDIN WITH (FORMAT csv, HEADER true, DELIMITER ',', NULL '')";
        const ALPHABET: &[u8] = b"COPYFROMSTDINtogglecsvhex(),'=;\"\t\n\\WFALSEtrue0123456789-";
        for _ in 0..8_000 {
            let mut s = if rng.chance(50) {
                BASE.as_bytes().to_vec()
            } else {
                (0..rng.below(80))
                    .map(|_| ALPHABET[rng.below(ALPHABET.len())])
                    .collect::<Vec<u8>>()
            };
            if rng.chance(50) {
                mutate(&mut rng, &mut s);
            }
            let text = String::from_utf8_lossy(&s);
            let _ = parse_copy_spec(&text);
        }
        // Plus the seed mutations of BASE counted above >= 8000 cases.
    }

    #[test]
    fn text_escapes_nulls_and_terminator() {
        let engine = fuzz_engine();
        let mut state = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
        // \x41 = 'A', \101 octal = 'A'; PostgreSQL has no \u escape
        // in COPY text — `\u` is a literal `u` (probed on PG 18.7),
        // so \u0041 decodes to "u0041". \N is a null px.
        state.feed(
            &engine,
            b"2026-12-11 10:00:00\t\\x41\\101\\u0041\t\\N\t7\n2026-12-11 10:00:01\tMSFT\t2.5\t8\n\\.\n",
        );
        assert_eq!(state.finish(&engine), 2);
        assert!(state.error.is_none(), "{:?}", state.error);
        let rows = text_rows(&engine, "SELECT sym, px, qty FROM fuzz_t ORDER BY ts");
        assert_eq!(
            rows,
            vec![
                vec![Some("AAu0041".into()), None, Some("7".into())],
                vec![Some("MSFT".into()), Some("2.5".into()), Some("8".into())],
            ]
        );
        // Phase 7d (Bug #15) + atomic COPY: a row after the `\.` EOF
        // marker is a protocol error (22P04) and the whole COPY is
        // discarded — zero of its rows land.
        let mut bad = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
        bad.feed(
            &engine,
            b"2026-12-11 10:00:02\tGOOG\t3.5\t9\n\\.\n2026-12-11 10:00:03\tIBM\t4.5\t10\n",
        );
        assert_eq!(bad.finish(&engine), 0);
        let err = bad.error.as_ref().expect("after-EOF error");
        assert_eq!(err.code, "22P04", "{err:?}");
        assert!(err.message.contains("after EOF"), "{err:?}");
        assert_eq!(row_count(&engine, "fuzz_t"), 2);
    }

    #[test]
    fn text_decoder_escape_classes_match_postgres() {
        // Every escape class PostgreSQL 18.7 accepts in COPY text
        // (probed on the oracle), plus #217's regression input: a
        // backslash followed by a literal TAB (the old encoder's
        // output) must decode to a TAB inside the field, not split
        // the field there.
        let engine = fuzz_engine();
        let mut state = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
        state.feed(
            &engine,
            b"2026-12-11 10:00:00\t\\b\\f\\n\\r\\t\\v\\\\\t1.5\t1\n\
              2026-12-11 10:00:01\t\\x41\\x4\\101\\07\t2.5\t2\n\
              2026-12-11 10:00:02\t\\xZZ\t3.5\t3\n\
              2026-12-11 10:00:03\t\\q\\8\\9\\'\\\"\t4.5\t4\n\
              2026-12-11 10:00:04\ta\\\tb\t5.5\t5\n\
              2026-12-11 10:00:05\t\\\\N\t6.5\t6\n\
              2026-12-11 10:00:06\ta\\\\\t7.5\t7\n\\.\n",
        );
        assert_eq!(state.finish(&engine), 7);
        assert!(state.error.is_none(), "{:?}", state.error);
        let rows = text_rows(&engine, "SELECT sym FROM fuzz_t ORDER BY qty");
        let syms: Vec<Option<String>> = rows.into_iter().map(|r| r[0].clone()).collect();
        assert_eq!(
            syms,
            vec![
                Some("\u{8}\u{c}\n\r\t\u{b}\\".to_string()),
                Some("A\u{4}A\u{7}".to_string()),
                Some("xZZ".to_string()),
                Some("q89'\"".to_string()),
                Some("a\tb".to_string()),
                Some("\\N".to_string()),
                Some("a\\".to_string()),
            ]
        );
    }

    #[test]
    fn text_decoder_escaped_custom_delimiter() {
        // With DELIMITER '|', `\|` is field content (never a split),
        // including at the very end of a field.
        let engine = fuzz_engine();
        let mut state = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT text, DELIMITER '|')",
            100,
        );
        state.feed(
            &engine,
            b"2026-12-11 10:10:00|a\\|b|1.5|1\n\
              2026-12-11 10:10:01|end\\||2.5|2\n\
              2026-12-11 10:10:02|a\\tb\\|c|3.5|3\n\\.\n",
        );
        assert_eq!(state.finish(&engine), 3);
        assert!(state.error.is_none(), "{:?}", state.error);
        let rows = text_rows(&engine, "SELECT sym FROM fuzz_t ORDER BY qty");
        let syms: Vec<Option<String>> = rows.into_iter().map(|r| r[0].clone()).collect();
        assert_eq!(
            syms,
            vec![
                Some("a|b".to_string()),
                Some("end|".to_string()),
                Some("a\tb|c".to_string()),
            ]
        );
    }

    #[test]
    fn text_continuation_line_and_embedded_dot_marker() {
        // PostgreSQL: a backslash before the LF escapes it, joining
        // the next physical line into one logical line whose field
        // contains the LF. Split across feed chunks to exercise the
        // buffered path too.
        let engine = fuzz_engine();
        let mut state = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
        state.feed(&engine, b"2026-12-11 10:20:00\ta\\\n");
        state.feed(&engine, b"b\t1.5\t1\n\\.\n");
        assert_eq!(state.finish(&engine), 1);
        assert!(state.error.is_none(), "{:?}", state.error);
        let rows = text_rows(&engine, "SELECT sym FROM fuzz_t");
        assert_eq!(rows, vec![vec![Some("a\nb".to_string())]]);

        // An embedded `\.` is a protocol error (22P04), as in
        // PostgreSQL, and the whole COPY is discarded. `\\.` (an
        // escaped backslash before a dot) is ordinary content.
        let mut bad = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
        bad.feed(&engine, b"2026-12-11 10:20:01\ta\\.b\t1.5\t2\n\\.\n");
        assert_eq!(bad.finish(&engine), 0);
        let err = bad.error.as_ref().expect("embedded-marker error");
        assert_eq!(err.code, "22P04", "{err:?}");
        assert!(
            err.message.contains("end-of-copy marker is not alone"),
            "{err:?}"
        );
        assert_eq!(row_count(&engine, "fuzz_t"), 1);

        let mut ok = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
        ok.feed(&engine, b"2026-12-11 10:20:02\t\\\\.\t1.5\t3\n\\.\n");
        assert_eq!(ok.finish(&engine), 1);
        assert!(ok.error.is_none(), "{:?}", ok.error);
        let rows = text_rows(&engine, "SELECT sym FROM fuzz_t WHERE qty = 3");
        assert_eq!(rows, vec![vec![Some("\\.".to_string())]]);
    }

    #[test]
    fn text_encoder_matches_postgres_escape_table() {
        // PG 18.7: \b \f \n \r \t \v \\ and \<delim> are escaped;
        // every other ASCII control (and DEL) is emitted raw.
        let value = "\u{8}\t\n\u{b}\u{c}\r\\\u{1}\u{7f}|";
        let mut s = String::new();
        escape_text_value(&mut s, value, '\t');
        assert_eq!(s, "\\b\\t\\n\\v\\f\\r\\\\\u{1}\u{7f}|");
        let mut b = Vec::new();
        escape_text_bytes(&mut b, value, '\t');
        assert_eq!(b, s.as_bytes());
        let mut s = String::new();
        escape_text_value(&mut s, value, '|');
        assert_eq!(s, "\\b\\t\\n\\v\\f\\r\\\\\u{1}\u{7f}\\|");
        let mut b = Vec::new();
        escape_text_bytes(&mut b, value, '|');
        assert_eq!(b, s.as_bytes());
        for c in (1u8..32).chain([127]) {
            if matches!(c, 8..=13) {
                continue;
            }
            let ch = char::from(c);
            let mut s = String::new();
            escape_text_value(&mut s, &ch.to_string(), '\t');
            assert_eq!(s, ch.to_string(), "control {c} must be raw");
        }
    }

    #[test]
    fn csv_quoting_header_and_crlf_split_chunks() {
        let engine = fuzz_engine();
        let mut state = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv, HEADER true)",
            100,
        );
        // Header, then a quoted symbol containing a doubled quote and a
        // comma, CRLF line endings, split inside the quoted field.
        let payload: &[u8] = b"ts,sym,px,qty\r\n2026-12-11 10:00:00,\"A\"\"B,C\",1.5,3\r\n2026-12-11 10:00:01,MSFT,,4\r\n";
        let cut = payload.iter().position(|b| *b == b'"').unwrap() + 2;
        state.feed(&engine, &payload[..cut]);
        state.feed(&engine, &payload[cut..]);
        assert_eq!(state.finish(&engine), 2);
        assert!(state.error.is_none(), "{:?}", state.error);
        let rows = text_rows(&engine, "SELECT sym, px, qty FROM fuzz_t ORDER BY ts");
        assert_eq!(rows[0][0], Some("A\"B,C".into()));
        assert_eq!(rows[0][2], Some("3".into()));
        // Unquoted empty px is NULL (CSV default null string is empty).
        assert_eq!(rows[1][1], None);
    }

    /// Durability-audit incidental finding ("CSV COPY rejects
    /// timestamp fields containing a space"): raw CSV rows with an
    /// unquoted space-containing timestamp load fine — the audit
    /// probe had sent psycopg `write_row` bytes, which are always
    /// TEXT-format (tab-delimited), under `FORMAT csv`. PostgreSQL
    /// rejects those bytes by converting the single field to the
    /// first column's type (invalid timestamp), attaching the
    /// offending line as CONTEXT; ours now does the same (conversion
    /// of supplied fields precedes the count check), so the error
    /// shows the tab-delimited line instead of a bare, misleading
    /// "missing data for column".
    #[test]
    fn csv_space_timestamp_loads_and_count_error_carries_line_context() {
        let engine = fuzz_engine();
        // Raw CSV, unquoted space-containing timestamps, no column list.
        let mut state = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
            100,
        );
        state.feed(
            &engine,
            b"2026-12-12 10:00:00,C,1.5,7\n2026-12-12 10:00:01,D,2.5,8\n",
        );
        assert_eq!(state.finish(&engine), 2);
        assert!(state.error.is_none(), "{:?}", state.error);
        assert_eq!(row_count(&engine, "fuzz_t"), 2);
        // Raw CSV with an explicit column list in a different order.
        let mut listed = make_state(
            engine.clone(),
            "COPY fuzz_t (qty, px, sym, ts) FROM STDIN WITH (FORMAT csv)",
            100,
        );
        listed.feed(&engine, b"9,3.5,E,2026-12-12 10:00:02\n");
        assert_eq!(listed.finish(&engine), 1);
        assert!(listed.error.is_none(), "{:?}", listed.error);
        assert_eq!(row_count(&engine, "fuzz_t"), 3);

        // The audit probe shape: TEXT-format (tab-delimited) bytes
        // under FORMAT csv parse as one field. PostgreSQL converts
        // that field to the first column's type and fails there
        // (22007 invalid timestamp), not with a count error; the
        // error must carry the offending line as CONTEXT.
        let mut bad = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
            100,
        );
        bad.feed(&engine, b"2026-12-12 10:00:03\tC\t1.5\t7\n");
        assert_eq!(bad.finish(&engine), 0);
        let err = bad.error.as_ref().expect("conversion error");
        assert_eq!(err.code, "22007", "{err:?}");
        assert!(err.message.contains("column \"ts\""), "{err:?}");
        assert!(err.message.contains("timestamp"), "{err:?}");
        let context = err.where_context.as_deref().unwrap_or("");
        assert!(
            context.contains("COPY fuzz_t, line 1, column ts: "),
            "context: {context:?}"
        );
        assert!(
            context.contains("2026-12-12 10:00:03\tC\t1.5\t7"),
            "context must show the tab-delimited line: {context:?}"
        );
        // The failed COPY landed nothing.
        assert_eq!(row_count(&engine, "fuzz_t"), 3);
    }

    /// PostgreSQL CSV quote handling (oracle-probed): a quote char
    /// anywhere in a field toggles quoted mode. Mid-field quotes are
    /// removed (`a"b"c` -> `abc`, `a""b` -> `ab`), a quoted field's
    /// doubled quote is a literal (`"a""b"` -> `a"b` under the
    /// default escape), text after a closing quote appends and a
    /// later quote reopens (`"ab"cd"ef"` -> `abcdef`), and a lone
    /// mid-field quote leaves the field unterminated (22P04).
    #[test]
    fn csv_quote_toggles_mid_field_like_postgres() {
        let engine = fuzz_engine();
        let mut state = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
            100,
        );
        state.feed(
            &engine,
            b"2026-12-11 10:00:00,a\"b\"c,1.5,3\n2026-12-11 10:00:01,a\"\"b,1.5,3\n2026-12-11 10:00:02,\"a\"\"b\",1.5,3\n2026-12-11 10:00:03,\"ab\"cd\"ef\",1.5,3\n",
        );
        assert_eq!(state.finish(&engine), 4);
        assert!(state.error.is_none(), "{:?}", state.error);
        let rows = text_rows(&engine, "SELECT sym FROM fuzz_t ORDER BY ts");
        let syms: Vec<Option<String>> = rows.iter().map(|r| r[0].clone()).collect();
        assert_eq!(
            syms,
            vec![
                Some("abc".to_string()),
                Some("ab".to_string()),
                Some("a\"b".to_string()),
                Some("abcdef".to_string()),
            ]
        );

        // Lone mid-field quote: unterminated (22P04), nothing lands.
        let mut bad = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
            100,
        );
        bad.feed(&engine, b"2026-12-11 10:00:04,a\"b,1.5,3\n");
        assert_eq!(bad.finish(&engine), 0);
        let err = bad.error.as_ref().expect("unterminated must error");
        assert_eq!(err.code, "22P04", "{err:?}");
        assert!(
            err.message.contains("unterminated CSV quoted field"),
            "{err:?}"
        );
        assert_eq!(row_count(&engine, "fuzz_t"), 4);
    }

    /// With a distinct ESCAPE char, PostgreSQL only treats escape as
    /// special before the quote or itself: `""` inside quotes closes
    /// and reopens (`"a""b"` -> `ab`), `\"` -> `"`, `\q` stays `\q`.
    #[test]
    fn csv_escape_distinct_char_matches_postgres() {
        let engine = fuzz_engine();
        let mut state = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv, ESCAPE '\\')",
            100,
        );
        state.feed(
            &engine,
            b"2026-12-11 10:00:00,\"a\"\"b\",1.5,3\n2026-12-11 10:00:01,\"a\\\"b\",1.5,3\n2026-12-11 10:00:02,\"a\\qb\",1.5,3\n",
        );
        assert_eq!(state.finish(&engine), 3);
        assert!(state.error.is_none(), "{:?}", state.error);
        let rows = text_rows(&engine, "SELECT sym FROM fuzz_t ORDER BY ts");
        let syms: Vec<Option<String>> = rows.iter().map(|r| r[0].clone()).collect();
        assert_eq!(
            syms,
            vec![
                Some("ab".to_string()),
                Some("a\"b".to_string()),
                Some("a\\qb".to_string()),
            ]
        );
    }

    /// CSV COPY TO encoder, byte-exact against PostgreSQL 18.7
    /// (oracle-probed): with ESCAPE != QUOTE, both the quote char and
    /// the escape char are prefixed with ESCAPE inside a quoted field
    /// (`a'b,c` -> `'a\'b,c'`, `a\b,c` -> `'a\\b,c'`); with the default
    /// ESCAPE == QUOTE this is quote doubling. An empty value is
    /// quoted only when the NULL string is empty (with `NULL '<N>'`
    /// it dumps as a bare empty field), and a value equal to the
    /// NULL string is quoted. Spaces never trigger quoting, and a
    /// lone escape char never triggers quoting either.
    #[test]
    fn csv_encoder_escape_rules_match_postgres() {
        let cases: &[(&str, Option<&str>, &str)] = &[
            // QUOTE ''', ESCAPE '\', NULL '<N>'
            (
                "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
                Some("a'b,c"),
                "'a\\'b,c'\n",
            ),
            (
                "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
                Some("a\\b,c"),
                "'a\\\\b,c'\n",
            ),
            (
                "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
                Some("a\\'b"),
                "'a\\\\\\'b'\n",
            ),
            (
                "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
                Some(""),
                "\n",
            ),
            (
                "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
                Some("<N>"),
                "'<N>'\n",
            ),
            (
                "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
                None,
                "<N>\n",
            ),
            (
                "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
                Some("a\\qb"),
                "a\\qb\n",
            ),
            (
                "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
                Some("a\nb"),
                "'a\nb'\n",
            ),
            (
                "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
                Some("  pad  "),
                "  pad  \n",
            ),
            // ESCAPE '!' with QUOTE '''': the bang escapes both.
            (
                "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '!')",
                Some("a!'b"),
                "'a!!!'b'\n",
            ),
            (
                "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '!')",
                Some("a'b"),
                "'a!'b'\n",
            ),
            (
                "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '!')",
                Some("a!b"),
                "a!b\n",
            ),
            // QUOTE '%', ESCAPE '\'.
            (
                "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '%', ESCAPE '\\')",
                Some("a%b"),
                "%a\\%b%\n",
            ),
            (
                "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '%', ESCAPE '\\')",
                Some("a\\b,c"),
                "%a\\\\b,c%\n",
            ),
            // Defaults: ESCAPE == QUOTE == '"', NULL ''.
            (
                "COPY t TO STDOUT WITH (FORMAT csv)",
                Some("a\"b"),
                "\"a\"\"b\"\n",
            ),
            ("COPY t TO STDOUT WITH (FORMAT csv)", Some(""), "\"\"\n"),
            ("COPY t TO STDOUT WITH (FORMAT csv)", Some("\\\\"), "\\\\\n"),
            ("COPY t TO STDOUT WITH (FORMAT csv)", None, "\n"),
            // QUOTE '''' only: escape defaults to \'', so it doubles.
            (
                "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''')",
                Some("a'b"),
                "'a''b'\n",
            ),
            (
                "COPY t TO STDOUT WITH (FORMAT csv, QUOTE '''')",
                Some("a\\'b"),
                "'a\\''b'\n",
            ),
        ];
        for (sql, value, expected) in cases {
            let spec = parse_copy_spec(sql).unwrap_or_else(|e| panic!("{sql}: {}", e.message));
            let row = [match value {
                Some(v) => Value::Text((*v).to_string()),
                None => Value::Null,
            }];
            let mut out = String::new();
            encode_csv_row(&spec, &row, &mut out);
            assert_eq!(out, *expected, "sql={sql} value={value:?}");
        }
        // CSV delimiter equal to the quote char is rejected (22023).
        for sql in [
            "COPY t TO STDOUT WITH (FORMAT csv, DELIMITER '\"')",
            "COPY t TO STDOUT WITH (FORMAT csv, QUOTE ',', ESCAPE '\\')",
            "COPY t FROM STDIN WITH (FORMAT csv, DELIMITER ';', QUOTE ';')",
        ] {
            let err = parse_copy_spec(sql).expect_err("quote == delimiter must be rejected");
            assert_eq!(err.code, "22023", "{sql}: {err:?}");
        }
    }

    /// The encoder's distinct-escape output above must read back
    /// through our own decoder to the original values (the decoder
    /// was already PG-correct; this pins both directions together),
    /// including an escape char immediately before the quote char.
    #[test]
    fn csv_escape_encoder_output_round_trips_through_decoder() {
        let engine = fuzz_engine();
        let mut state = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv, QUOTE '''', ESCAPE '\\', NULL '<N>')",
            100,
        );
        state.feed(
            &engine,
            b"2026-12-11 10:00:00,'a\\\\\\'b',1.5,3\n2026-12-11 10:00:01,'a\\\\b,c',1.5,3\n2026-12-11 10:00:02,,1.5,3\n2026-12-11 10:00:03,'<N>',1.5,3\n2026-12-11 10:00:04,<N>,1.5,3\n",
        );
        assert_eq!(state.finish(&engine), 5);
        assert!(state.error.is_none(), "{:?}", state.error);
        let rows = text_rows(&engine, "SELECT sym FROM fuzz_t ORDER BY ts");
        let syms: Vec<Option<String>> = rows.iter().map(|r| r[0].clone()).collect();
        assert_eq!(
            syms,
            vec![
                Some("a\\'b".to_string()),
                Some("a\\b,c".to_string()),
                Some(String::new()),
                Some("<N>".to_string()),
                None,
            ]
        );
    }

    /// PostgreSQL encodes the COPY header line with the row format:
    /// under CSV a column named `a,b` dumps as `"a,b"` and a name
    /// containing the quote char is escaped, never text-escaped.
    #[test]
    fn csv_header_line_uses_csv_encoding() {
        let mk = |name: &str| ColumnDef {
            name: name.to_string(),
            ty: ColumnType::Symbol,
            id: 0,
            default: None,
            typmod: -1,
        };
        let defs = vec![mk("a,b"), mk("c'd"), mk("plain")];
        let spec = parse_copy_spec(
            "COPY t TO STDOUT WITH (FORMAT csv, HEADER true, QUOTE '''', ESCAPE '\\')",
        )
        .expect("spec");
        assert_eq!(encode_header_line(&spec, &defs), "'a,b','c\\'d',plain\n");
        let spec =
            parse_copy_spec("COPY t TO STDOUT WITH (FORMAT csv, HEADER true)").expect("spec");
        assert_eq!(encode_header_line(&spec, &defs), "\"a,b\",c'd,plain\n");
        let spec =
            parse_copy_spec("COPY t TO STDOUT WITH (FORMAT text, HEADER true)").expect("spec");
        assert_eq!(encode_header_line(&spec, &defs), "a,b\tc'd\tplain\n");
    }

    /// Structural COPY errors are 22P04 in PostgreSQL (missing data,
    /// extra data), and supplied fields are converted before the
    /// count check: a short row whose supplied prefix converts
    /// cleanly reports the missing column.
    #[test]
    fn csv_count_errors_are_22p04_after_prefix_conversion() {
        let engine = fuzz_engine();
        let mut short = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
            100,
        );
        short.feed(&engine, b"2026-12-11 10:00:00,AAPL\n");
        assert_eq!(short.finish(&engine), 0);
        let err = short.error.as_ref().expect("short row must error");
        assert_eq!(err.code, "22P04", "{err:?}");
        assert!(
            err.message.contains("missing data for column \"px\""),
            "{err:?}"
        );

        let mut long = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
            100,
        );
        long.feed(&engine, b"2026-12-11 10:00:00,AAPL,1.5,3,EXTRA\n");
        assert_eq!(long.finish(&engine), 0);
        let err = long.error.as_ref().expect("long row must error");
        assert_eq!(err.code, "22P04", "{err:?}");
        assert!(
            err.message
                .contains("extra data after last expected column"),
            "{err:?}"
        );
        assert_eq!(row_count(&engine, "fuzz_t"), 0);
    }

    /// PostgreSQL CSV requires one consistent row-terminator style
    /// per COPY (oracle-probed): LF then CRLF is "unquoted carriage
    /// return found in data", CRLF then LF is "unquoted newline
    /// found in data" (both 22P04), including a CRLF split across
    /// chunks. A consistent style (LF, CRLF or CR) loads fine.
    #[test]
    fn csv_mixed_eol_styles_are_rejected_like_postgres() {
        let engine = fuzz_engine();
        let mut mixed = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
            100,
        );
        mixed.feed(
            &engine,
            b"2026-12-11 10:00:00,A,1.5,3\n2026-12-11 10:00:01,B,1.5,3\r\n",
        );
        assert_eq!(mixed.finish(&engine), 0);
        let err = mixed.error.as_ref().expect("mixed EOL must error");
        assert_eq!(err.code, "22P04", "{err:?}");
        assert!(
            err.message
                .contains("unquoted carriage return found in data"),
            "{err:?}"
        );
        assert_eq!(row_count(&engine, "fuzz_t"), 0);

        // CRLF split across chunks, then a bare LF: unquoted newline.
        let mut split = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
            100,
        );
        split.feed(&engine, b"2026-12-11 10:00:02,C,1.5,3\r");
        split.feed(&engine, b"\n2026-12-11 10:00:03,D,1.5,3\n");
        assert_eq!(split.finish(&engine), 0);
        let err = split.error.as_ref().expect("mixed EOL must error");
        assert_eq!(err.code, "22P04", "{err:?}");
        assert!(
            err.message.contains("unquoted newline found in data"),
            "{err:?}"
        );
        assert_eq!(row_count(&engine, "fuzz_t"), 0);

        // Consistent CRLF loads.
        let mut ok = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
            100,
        );
        ok.feed(
            &engine,
            b"2026-12-11 10:00:04,E,1.5,3\r\n2026-12-11 10:00:05,F,1.5,3\r\n",
        );
        assert_eq!(ok.finish(&engine), 2);
        assert!(ok.error.is_none(), "{:?}", ok.error);
    }

    /// F2 (durability audit): a standalone COPY whose DEFERRED live
    /// fsync fails has already published its rows and fsynced the
    /// journal COMMIT + segments, so the outcome is decided
    /// COMMITTED (a crash redoes the merge from the journal). The
    /// copy must report success (committed-and-acked) with writes
    /// banned until restart — previously it returned a client error
    /// while the rows survived in-process and after restart.
    #[test]
    fn standalone_copy_deferred_sync_failure_reports_committed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(crate::Engine::open(dir.path()).expect("disk engine"));
        engine
            .execute("CREATE TABLE c_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            .expect("create");
        // Seed one row so the COPY merges into an existing partition
        // (Segment placement, deferred live sync) on this thread.
        engine
            .execute("INSERT INTO c_t VALUES ('2026-12-11 09:00:00', 'IBM', 0.5, 1)")
            .expect("seed");
        // Chunk size 1: rows land in segment files during feed
        // (before the fault is armed); finish() then only commits.
        let mut state = make_state(engine.clone(), "COPY c_t FROM STDIN", 1);
        state.feed(
            &engine,
            b"2026-12-11 10:00:00\tAAPL\t1.5\t3\n2026-12-11 10:00:01\tMSFT\t2.5\t4\n",
        );
        assert!(state.error.is_none(), "{:?}", state.error);
        crate::partition::set_deferred_sync_fault(true);
        let committed = state.finish(&engine);
        crate::partition::set_deferred_sync_fault(false);
        assert!(
            state.error.is_none(),
            "deferred-sync failure must not error the client: {:?}",
            state.error
        );
        assert_eq!(committed, 2, "COPY must ack as committed");
        assert_eq!(row_count(&engine, "c_t"), 3, "rows visible exactly once");
        // Writes are banned until a restart reconciles the journal.
        let after = engine.execute("INSERT INTO c_t VALUES ('2026-12-11 11:00:00', 'GE', 9.5, 1)");
        assert!(
            after.is_err(),
            "writes must be banned after deferred-sync failure"
        );
        // The journal COMMIT is retained on disk for recovery redo
        // (not discarded): exactly one copy-<txid> journal remains.
        let txdir = dir.path().join(".tx");
        let journals: Vec<String> = std::fs::read_dir(&txdir)
            .expect(".tx dir")
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("copy-"))
            .collect();
        assert_eq!(journals.len(), 1, "journal must be retained: {journals:?}");
        // Restart: recovery redoes/reconciles from the journal; the
        // acked rows are present exactly once and writes work again.
        drop(state);
        drop(engine);
        let reopened = Arc::new(crate::Engine::open(dir.path()).expect("reopen"));
        assert_eq!(row_count(&reopened, "c_t"), 3, "rows durable exactly once");
        reopened
            .execute("INSERT INTO c_t VALUES ('2026-12-11 11:00:00', 'GE', 9.5, 1)")
            .expect("writes allowed again after restart");
        assert_eq!(row_count(&reopened, "c_t"), 4);
    }

    /// The other half of the deferred-sync finding: after a
    /// successful commit sync the journal discard's result must not
    /// be ignored. `CopyJournal::discard` dir-syncs strictly and
    /// propagates a failure (the exec success path then bans writes
    /// while keeping the committed outcome, since a resurrected
    /// journal redoes the same merge idempotently).
    #[test]
    fn copy_journal_discard_propagates_dir_sync_failure() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut journal = crate::sql::tx::CopyJournal::create(dir.path(), 424242, "c_t", 1)
            .expect("journal create");
        journal.commit("c_t", 1, &[]).expect("journal commit");
        crate::partition::set_sync_dir_fault(true);
        let discarded = journal.discard();
        crate::partition::set_sync_dir_fault(false);
        assert!(
            discarded.is_err(),
            "discard must propagate the dir-sync failure, not ignore it"
        );
    }

    #[test]
    fn csv_defaults_apply_per_option_not_only_when_all_are_absent() {
        // PostgreSQL's CSV defaults are applied to each option the client
        // did not give. Setting NULL alone must NOT leave the text-format
        // TAB delimiter, and setting DELIMITER alone must NOT leave the
        // text-format `\N` null string (the CSV NULL-only delimiter default; see docs/LOADING-CSV.md).
        let spec = parse_copy_spec("COPY t FROM STDIN WITH (FORMAT csv, NULL 'x')").unwrap();
        assert_eq!(spec.delimiter, ",");
        assert_eq!(spec.null_str, "x");
        assert_eq!(spec.quote, b'"');
        assert_eq!(spec.escape, Some(b'"'));

        let spec = parse_copy_spec("COPY t FROM STDIN WITH (FORMAT csv, DELIMITER '|')").unwrap();
        assert_eq!(spec.delimiter, "|");
        assert_eq!(spec.null_str, "");
        assert_eq!(spec.escape, Some(b'"'));

        // Options given before FORMAT csv get the same treatment.
        let spec = parse_copy_spec("COPY t FROM STDIN WITH (NULL 'x', FORMAT csv)").unwrap();
        assert_eq!(spec.delimiter, ",");
        assert_eq!(spec.null_str, "x");

        // An explicit empty ESCAPE is rejected, as in PostgreSQL
        // (0A000); escaping cannot be disabled that way.
        let err = parse_copy_spec("COPY t FROM STDIN WITH (FORMAT csv, ESCAPE '')")
            .expect_err("empty ESCAPE must be rejected");
        assert_eq!(err.code, "0A000");
        assert!(err.message.contains("single one-byte"), "{}", err.message);

        // Explicit values, including the text defaults, are never
        // overwritten by CSV defaults.
        let spec = parse_copy_spec("COPY t FROM STDIN WITH (FORMAT csv, NULL '')").unwrap();
        assert_eq!(spec.null_str, "");
        let spec = parse_copy_spec("COPY t FROM STDIN WITH (FORMAT text, NULL 'x')").unwrap();
        assert_eq!(spec.delimiter, "\t");
        assert_eq!(spec.null_str, "x");

        // End to end: a comma-separated row with the custom NULL spelling
        // lands two fields (the old code saw one TAB-delimited field).
        let engine = fuzz_engine();
        let mut state = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv, NULL 'x')",
            100,
        );
        state.feed(
            &engine,
            b"2026-12-11 10:00:00,MSFT,x,3\n2026-12-11 10:00:01,AAPL,1.5,4\n",
        );
        assert_eq!(state.finish(&engine), 2);
        assert!(state.error.is_none(), "{:?}", state.error);
        let rows = text_rows(&engine, "SELECT sym, px FROM fuzz_t ORDER BY ts");
        assert_eq!(rows[0], vec![Some("MSFT".into()), None]);
        assert_eq!(rows[1], vec![Some("AAPL".into()), Some("1.5".into())]);
    }

    #[test]
    fn bad_copy_rows_report_line_and_column() {
        let engine = fuzz_engine();
        let mut state = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv)",
            100,
        );
        state.feed(
            &engine,
            b"2026-12-11 10:00:00,AAPL,1.5,3\n2026-12-11 10:00:01,MSFT,not-a-number,4\n",
        );
        assert_eq!(state.finish(&engine), 0);
        let err = state.error.as_ref().expect("bad double must error");
        assert!(err.message.contains("line 2"), "{err:?}");
        assert!(err.message.contains("column \"px\""), "{err:?}");
        assert_eq!(err.column.as_deref(), Some("px"));

        // A missing field names the first absent column and its line;
        // HEADER lines are counted as physical lines too.
        let engine = fuzz_engine();
        let mut state = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT csv, HEADER true)",
            100,
        );
        state.feed(
            &engine,
            b"ts,sym,px,qty\n2026-12-11 10:00:00,AAPL,1.5,3\n2026-12-11 10:00:01,MSFT,2.5\n",
        );
        assert_eq!(state.finish(&engine), 0);
        let err = state.error.as_ref().expect("short row must error");
        assert!(err.message.contains("line 3"), "{err:?}");
        assert!(err.message.contains("column \"qty\""), "{err:?}");
    }

    #[test]
    fn binary_widths_and_truncation() {
        let engine = Arc::new(Engine::in_memory());
        engine
            .execute("CREATE TABLE bin_t (ts TIMESTAMP, flag BOOLEAN, qty LONG, px DOUBLE)")
            .expect("create");
        let mut state = make_state(
            engine.clone(),
            "COPY bin_t FROM STDIN WITH (FORMAT binary)",
            100,
        );
        let us: i64 = 850_298_400_000_000;
        let mut p: Vec<u8> = Vec::new();
        p.extend_from_slice(BINARY_HEADER);
        p.extend_from_slice(&0i32.to_be_bytes());
        p.extend_from_slice(&0i32.to_be_bytes());
        // qty as i16, px as f32
        p.extend_from_slice(&4i16.to_be_bytes());
        p.extend_from_slice(&8i32.to_be_bytes());
        p.extend_from_slice(&us.to_be_bytes());
        p.extend_from_slice(&1i32.to_be_bytes());
        p.push(1);
        p.extend_from_slice(&2i32.to_be_bytes());
        p.extend_from_slice(&(-7i16).to_be_bytes());
        p.extend_from_slice(&4i32.to_be_bytes());
        p.extend_from_slice(&(1.5f32).to_be_bytes());
        // qty as i32, px NULL
        p.extend_from_slice(&4i16.to_be_bytes());
        p.extend_from_slice(&8i32.to_be_bytes());
        p.extend_from_slice(&(us + 1_000_000).to_be_bytes());
        p.extend_from_slice(&1i32.to_be_bytes());
        p.push(0);
        p.extend_from_slice(&4i32.to_be_bytes());
        p.extend_from_slice(&123_456i32.to_be_bytes());
        p.extend_from_slice(&(-1i32).to_be_bytes());
        p.extend_from_slice(&(-1i16).to_be_bytes());
        state.feed(&engine, &p);
        assert_eq!(state.finish(&engine), 2);
        assert!(state.error.is_none(), "{:?}", state.error);
        let rows = text_rows(&engine, "SELECT flag, qty, px FROM bin_t ORDER BY ts");
        assert_eq!(
            rows[0],
            vec![Some("t".into()), Some("-7".into()), Some("1.5".into())]
        );
        assert_eq!(rows[1][0], Some("f".into()));
        assert_eq!(rows[1][1], Some("123456".into()));
        assert_eq!(rows[1][2], None);

        // Truncated second row: atomic COPY discards the whole load,
        // including the complete first row.
        let mut bad = make_state(
            engine.clone(),
            "COPY bin_t FROM STDIN WITH (FORMAT binary)",
            100,
        );
        bad.feed(&engine, &p[..p.len() - 5]);
        assert_eq!(bad.finish(&engine), 0);
        assert!(bad.error.is_some());
        assert_eq!(row_count(&engine, "bin_t"), 2);
    }

    /// One binary row (ts, sym, px, qty) for the EOF-marker tests.
    fn binary_row(us: i64, sym: &str, px: f64, qty: i64) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(&4i16.to_be_bytes());
        p.extend_from_slice(&8i32.to_be_bytes());
        p.extend_from_slice(&us.to_be_bytes());
        p.extend_from_slice(&(sym.len() as i32).to_be_bytes());
        p.extend_from_slice(sym.as_bytes());
        p.extend_from_slice(&8i32.to_be_bytes());
        p.extend_from_slice(&px.to_be_bytes());
        p.extend_from_slice(&8i32.to_be_bytes());
        p.extend_from_slice(&qty.to_be_bytes());
        p
    }

    fn binary_stream(rows: &[(i64, &str, f64, i64)], trailer: bool) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(BINARY_HEADER);
        p.extend_from_slice(&0i32.to_be_bytes());
        p.extend_from_slice(&0i32.to_be_bytes());
        for r in rows {
            p.extend_from_slice(&binary_row(r.0, r.1, r.2, r.3));
        }
        if trailer {
            p.extend_from_slice(&(-1i16).to_be_bytes());
        }
        p
    }

    #[test]
    fn binary_data_after_trailer_is_protocol_error() {
        let engine = fuzz_engine();
        let us = 850_298_400_000_000i64;
        // Same-chunk: trailer followed by a second stream.
        let mut payload = binary_stream(&[(us, "AAPL", 1.5, 3)], true);
        payload.extend_from_slice(&binary_stream(&[(us + 1_000_000, "MSFT", 2.5, 4)], true));
        let mut state = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT binary)",
            100,
        );
        state.feed(&engine, &payload);
        assert_eq!(state.finish(&engine), 0, "atomic COPY: nothing lands");
        let err = state.error.as_ref().expect("after-trailer error");
        assert_eq!(err.code, "22P04", "{err:?}");
        assert!(err.message.contains("after EOF"), "{err:?}");
        assert_eq!(row_count(&engine, "fuzz_t"), 0);

        // Next-CopyData shape (the Bug #15 repro: header+rows+trailer
        // per chunk write, repeated).
        let mut state = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT binary)",
            100,
        );
        state.feed(&engine, &binary_stream(&[(us, "AAPL", 1.5, 3)], true));
        assert!(state.error.is_none(), "{:?}", state.error);
        state.feed(
            &engine,
            &binary_stream(&[(us + 1_000_000, "MSFT", 2.5, 4)], true),
        );
        let err = state.error.as_ref().expect("after-trailer error");
        assert_eq!(err.code, "22P04", "{err:?}");
        assert_eq!(state.finish(&engine), 0);
        assert_eq!(row_count(&engine, "fuzz_t"), 0);

        // Repeated header mid-stream (no trailer between).
        let mut payload = binary_stream(&[(us, "AAPL", 1.5, 3)], false);
        payload.extend_from_slice(BINARY_HEADER);
        payload.extend_from_slice(&0i32.to_be_bytes());
        payload.extend_from_slice(&0i32.to_be_bytes());
        payload.extend_from_slice(&binary_row(us + 1_000_000, "MSFT", 2.5, 4));
        let mut state = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT binary)",
            100,
        );
        state.feed(&engine, &payload);
        let err = state.error.as_ref().expect("repeated-header error");
        assert_eq!(err.code, "22P04", "{err:?}");
        assert!(err.message.contains("header"), "{err:?}");
        assert_eq!(state.finish(&engine), 0);
    }

    #[test]
    fn binary_missing_trailer_at_copy_done_is_accepted() {
        let engine = fuzz_engine();
        let us = 850_298_400_000_000i64;
        let mut state = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT binary)",
            100,
        );
        state.feed(&engine, &binary_stream(&[(us, "AAPL", 1.5, 3)], false));
        assert_eq!(state.finish(&engine), 1);
        assert!(state.error.is_none(), "{:?}", state.error);
    }

    #[test]
    fn binary_pg_file_trailer_is_accepted() {
        // PostgreSQL writes a 4-byte -1 file trailer after the 2-byte
        // row terminator (real drivers send both, sometimes split
        // across CopyData messages); accept it, still reject junk.
        let engine = fuzz_engine();
        let us = 850_298_400_000_000i64;
        let mut payload = binary_stream(&[(us, "AAPL", 1.5, 3)], true);
        payload.extend_from_slice(&(-1i32).to_be_bytes());
        let mut state = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT binary)",
            100,
        );
        state.feed(&engine, &payload);
        assert_eq!(state.finish(&engine), 1);
        assert!(state.error.is_none(), "{:?}", state.error);

        // Split trailer across chunks: 2 bytes, then 2 bytes.
        let mut state = make_state(
            engine.clone(),
            "COPY fuzz_t FROM STDIN WITH (FORMAT binary)",
            100,
        );
        let mut first = binary_stream(&[(us, "AAPL", 1.5, 3)], true);
        first.extend_from_slice(&[0xFF, 0xFF]);
        state.feed(&engine, &first);
        assert!(state.error.is_none(), "{:?}", state.error);
        state.feed(&engine, &[0xFF, 0xFF]);
        assert!(state.error.is_none(), "{:?}", state.error);
        assert_eq!(state.finish(&engine), 1);
    }

    #[test]
    fn text_data_after_eof_in_next_chunk_is_protocol_error() {
        let engine = fuzz_engine();
        let mut state = make_state(engine.clone(), "COPY fuzz_t FROM STDIN", 100);
        state.feed(&engine, b"2026-12-11 10:00:00\tAAPL\t1.5\t3\n\\.\n");
        assert!(state.error.is_none(), "{:?}", state.error);
        state.feed(&engine, b"2026-12-11 10:00:01\tMSFT\t2.5\t4\n");
        let err = state.error.as_ref().expect("after-EOF error");
        assert_eq!(err.code, "22P04", "{err:?}");
        assert_eq!(state.finish(&engine), 0);
        assert_eq!(row_count(&engine, "fuzz_t"), 0);
    }

    #[test]
    fn copy_out_roundtrip_through_parser() {
        let engine = fuzz_engine();
        engine
            .execute(
                "INSERT INTO fuzz_t VALUES \
                 ('2026-12-11 10:00:00', 'AAPL', 1.5, 3), \
                 ('2026-12-11 10:00:01', 'M,B', 2.5, 4)",
            )
            .expect("seed");
        // Snapshot the source rows once: each roundtrip appends to
        // fuzz_t, so re-selecting per format would encode duplicates.
        let rows = match engine
            .execute("SELECT ts, sym, px, qty FROM fuzz_t ORDER BY ts")
            .expect("select")
        {
            crate::QueryResult::Rows(rs) => rs.rows(),
            other => panic!("{other:?}"),
        };
        for fmt_sql in [
            "COPY fuzz_t TO STDOUT",
            "COPY fuzz_t TO STDOUT WITH (FORMAT csv, HEADER true)",
            "COPY fuzz_t TO STDOUT WITH (FORMAT binary)",
        ] {
            let spec = parse_copy_spec(fmt_sql).expect("out spec");
            let handle = engine.lookup_table(&spec.table).expect("handle");
            let schema = handle.schema().to_vec();
            let defs = schema.clone();
            let rows = &rows;
            let chunks = encode_copy_out(&spec, &defs, rows, None).expect("encode copy out");
            let payload: Vec<u8> = chunks.concat();
            // Feed back through a parser instance (fresh table name in
            // the spec is irrelevant for parsing).
            let in_sql = fmt_sql.replace("TO STDOUT", "FROM STDIN");
            let mut state = make_state(engine.clone(), &in_sql, 100);
            state.feed(&engine, &payload);
            let committed = state.finish(&engine);
            assert_eq!(committed, 2, "{fmt_sql}");
            assert!(state.error.is_none(), "{fmt_sql}: {:?}", state.error);
        }
        assert_eq!(row_count(&engine, "fuzz_t"), 2 + 6);
    }

    #[test]
    fn numeric_copy_binary_and_text_roundtrip() {
        // Task N3 (§12.4/§12.5): PG binary numeric (OID 1700) COPY IN
        // decodes via Decimal::from_pg_binary, text COPY IN parses,
        // COPY OUT binary encodes via to_pg_binary, and malformed
        // binary numerics are data errors (22P02), never panics.
        let engine = Arc::new(Engine::in_memory());
        engine
            .execute("CREATE TABLE num_t (ts TIMESTAMP, amount NUMERIC(10,2), big NUMERIC(38,4))")
            .expect("create num_t");
        // Binary COPY timestamps are i64 µs since 2000-01-01 UTC:
        // 2026-12-11 10:00:00 UTC.
        let base: i64 = 850_298_400_000_000;
        let dec = |s: &str| Decimal::parse(s).expect("decimal");
        let bin_rows: [(i64, Option<Decimal>, Option<Decimal>); 3] = [
            (
                base,
                Some(dec("1.01")),
                Some(dec("123456789012345678901234567890.1234")),
            ),
            (base + 60_000_000, Some(dec("-2.50")), None),
            (base + 120_000_000, None, Some(dec("1.5"))),
        ];
        let mut payload = BINARY_HEADER.to_vec();
        payload.extend_from_slice(&0i32.to_be_bytes());
        payload.extend_from_slice(&0i32.to_be_bytes());
        for (ts, amount, big) in &bin_rows {
            payload.extend_from_slice(&3i16.to_be_bytes());
            payload.extend_from_slice(&8i32.to_be_bytes());
            payload.extend_from_slice(&ts.to_be_bytes());
            for field in [amount, big] {
                match field {
                    None => payload.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(d) => {
                        let bin = d.to_pg_binary();
                        payload.extend_from_slice(&(bin.len() as i32).to_be_bytes());
                        payload.extend_from_slice(&bin);
                    }
                }
            }
        }
        payload.extend_from_slice(&(-1i16).to_be_bytes());
        let mut state = make_state(
            engine.clone(),
            "COPY num_t FROM STDIN WITH (FORMAT binary)",
            100,
        );
        state.feed(&engine, &payload);
        assert!(state.error.is_none(), "binary COPY IN: {:?}", state.error);
        let n = state.finish(&engine);
        assert_eq!(n, 3, "binary COPY IN rows (err={:?})", state.error);
        assert_eq!(
            text_rows(&engine, "SELECT amount, big FROM num_t ORDER BY ts"),
            vec![
                vec![
                    Some("1.01".to_string()),
                    Some("123456789012345678901234567890.1234".to_string())
                ],
                vec![Some("-2.50".to_string()), None],
                vec![None, Some("1.5000".to_string())],
            ],
            "binary COPY IN stored values (typmod scales applied)"
        );
        // Text COPY IN parses decimal text at storage conversion.
        let mut text_state = make_state(engine.clone(), "COPY num_t FROM STDIN", 100);
        text_state.feed(
            &engine,
            b"2026-12-11 10:03:00\t3.33\t0.0001\n2026-12-11 10:04:00\t\\N\t\\N\n",
        );
        assert_eq!(text_state.finish(&engine), 2, "text COPY IN rows");
        assert!(
            text_state.error.is_none(),
            "text COPY IN: {:?}",
            text_state.error
        );
        // Binary COPY OUT round-trips through from_pg_binary.
        let spec = parse_copy_spec("COPY num_t TO STDOUT WITH (FORMAT binary)").expect("out spec");
        let defs = engine
            .lookup_table("num_t")
            .expect("handle")
            .schema()
            .to_vec();
        let rs = match engine
            .execute("SELECT ts, amount, big FROM num_t ORDER BY ts")
            .expect("select")
        {
            crate::QueryResult::Rows(rs) => rs,
            other => panic!("{other:?}"),
        };
        let chunks = encode_copy_out(&spec, &defs, &rs.rows(), None).expect("encode copy out");
        let bytes = chunks.concat();
        let mut pos = BINARY_HEADER.len() + 8; // header + 2 extension words
        let mut decoded: Vec<(Option<Decimal>, Option<Decimal>)> = Vec::new();
        // Encoder chunks carry no -1 trailer (pgwire appends it at
        // the transport layer), so stop at end of buffer.
        while pos + 2 <= bytes.len() {
            let nfields = i16::from_be_bytes([bytes[pos], bytes[pos + 1]]);
            pos += 2;
            if nfields == -1 {
                break;
            }
            assert_eq!(nfields, 3);
            let mut fields = Vec::new();
            for fi in 0..3 {
                let len = i32::from_be_bytes([
                    bytes[pos],
                    bytes[pos + 1],
                    bytes[pos + 2],
                    bytes[pos + 3],
                ]);
                pos += 4;
                if len < 0 {
                    fields.push(None);
                } else {
                    let raw = &bytes[pos..pos + len as usize];
                    pos += len as usize;
                    if fi == 0 {
                        fields.push(None); // ts µs field, not decoded here
                    } else {
                        fields.push(Some(Decimal::from_pg_binary(raw).expect("decode numeric")));
                    }
                }
            }
            decoded.push((fields[1].clone(), fields[2].clone()));
        }
        assert_eq!(
            decoded,
            vec![
                (
                    Some(dec("1.01")),
                    Some(dec("123456789012345678901234567890.1234"))
                ),
                (Some(dec("-2.50")), None),
                (None, Some(dec("1.5"))),
                (Some(dec("3.33")), Some(dec("0.0001"))),
                (None, None),
            ],
            "binary COPY OUT values"
        );
        // Disk engine: binary COPY IN lands through the tx disk path
        // (segment files + typed writes) and survives a reopen.
        let dir = tempfile::tempdir().expect("tempdir");
        {
            let disk = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
            disk.execute(
                "CREATE TABLE num_t (ts TIMESTAMP, amount NUMERIC(10,2), big NUMERIC(38,4))",
            )
            .expect("create disk num_t");
            let mut one = BINARY_HEADER.to_vec();
            one.extend_from_slice(&0i32.to_be_bytes());
            one.extend_from_slice(&0i32.to_be_bytes());
            one.extend_from_slice(&3i16.to_be_bytes());
            one.extend_from_slice(&8i32.to_be_bytes());
            one.extend_from_slice(&base.to_be_bytes());
            for d in [dec("7.77"), dec("8.8888")] {
                let bin = d.to_pg_binary();
                one.extend_from_slice(&(bin.len() as i32).to_be_bytes());
                one.extend_from_slice(&bin);
            }
            one.extend_from_slice(&(-1i16).to_be_bytes());
            let mut st = make_state(
                disk.clone(),
                "COPY num_t FROM STDIN WITH (FORMAT binary)",
                100,
            );
            st.feed(&disk, &one);
            assert!(st.error.is_none(), "disk binary COPY IN: {:?}", st.error);
            let n = st.finish(&disk);
            assert_eq!(n, 1, "disk binary COPY IN rows (err={:?})", st.error);
            assert_eq!(
                text_rows(&disk, "SELECT amount, big FROM num_t"),
                vec![vec![Some("7.77".to_string()), Some("8.8888".to_string())]],
                "disk COPY IN stored values"
            );
        }
        let disk = Engine::open(dir.path()).expect("reopen disk engine");
        assert_eq!(
            text_rows(&disk, "SELECT amount, big FROM num_t"),
            vec![vec![Some("7.77".to_string()), Some("8.8888".to_string())]],
            "disk COPY IN values survive reopen"
        );
        // Malformed binary numeric (truncated base-1000 digits) is a
        // 22P02 data error at COPY IN, not a panic or silent NULL.
        let mut bad = BINARY_HEADER.to_vec();
        bad.extend_from_slice(&0i32.to_be_bytes());
        bad.extend_from_slice(&0i32.to_be_bytes());
        bad.extend_from_slice(&2i16.to_be_bytes());
        bad.extend_from_slice(&8i32.to_be_bytes());
        bad.extend_from_slice(&base.to_be_bytes());
        bad.extend_from_slice(&2i32.to_be_bytes());
        bad.extend_from_slice(&[0x7f, 0xff]); // ndigits=32767, truncated
        bad.extend_from_slice(&(-1i32).to_be_bytes());
        bad.extend_from_slice(&(-1i16).to_be_bytes());
        let mut bad_state = make_state(
            engine.clone(),
            "COPY num_t FROM STDIN WITH (FORMAT binary)",
            100,
        );
        bad_state.feed(&engine, &bad);
        let err = bad_state
            .error
            .as_ref()
            .expect("malformed binary numeric must error");
        assert_eq!(err.code, "22P02", "{err:?}");
    }

    #[test]
    fn copy_out_rs_matches_rows_encoder_all_formats() {
        // The ResultSet encoder must be byte-identical to the rows
        // encoder (which materialises symbol text) for text, csv and
        // binary, including NULL symbols/values and empty results.
        let engine = fuzz_engine();
        engine
            .execute(
                "INSERT INTO fuzz_t VALUES \
                 ('2026-12-11 10:00:00', 'AAPL', 1.5, 3), \
                 ('2026-12-11 10:00:01', NULL, NULL, NULL), \
                 ('2026-12-11 10:00:02', 'M,B', 2.5, 4)",
            )
            .expect("seed");
        let handle = engine.lookup_table("fuzz_t").expect("handle");
        let defs = handle.schema().to_vec();
        for fmt_sql in [
            "COPY fuzz_t TO STDOUT",
            "COPY fuzz_t TO STDOUT WITH (FORMAT csv, HEADER true)",
            "COPY fuzz_t TO STDOUT WITH (FORMAT binary)",
            "COPY fuzz_t TO STDOUT WITH (FORMAT csv)",
        ] {
            let spec = parse_copy_spec(fmt_sql).expect("out spec");
            for select_sql in [
                "SELECT ts, sym, px, qty FROM fuzz_t ORDER BY ts",
                "SELECT ts, sym, px, qty FROM fuzz_t WHERE px > 1000",
            ] {
                let rs = match engine.execute(select_sql).expect("select") {
                    crate::QueryResult::Rows(rs) => rs,
                    other => panic!("{other:?}"),
                };
                let old = encode_copy_out(&spec, &defs, &rs.rows(), None).expect("encode rows");
                let new = encode_copy_out_rs(&spec, &defs, &rs, None).expect("encode rs");
                assert_eq!(old, new, "fmt={fmt_sql} select={select_sql}");
            }
        }
    }

    #[test]
    fn copy_out_rs_bulk_matches_reference_all_formats() {
        // >= 8192 rows take the parallel columnar encoder. Its bytes must
        // equal the reference rows encoder exactly (text, csv, binary),
        // including floats that need shortest-round-trip formatting,
        // nanosecond timestamps, NULLs, and delimiters needing escapes.
        let engine = fuzz_engine();
        let mut vals = Vec::new();
        for i in 0..10_000usize {
            let sym = match i % 7 {
                0 => "NULL".to_string(),
                1 => "'A,B'".to_string(), // CSV delimiter / quote
                2 => "'back\\\\slash'".to_string(),
                _ => "'S'".to_string(),
            };
            let px = match i % 5 {
                0 => "NULL".to_string(),
                1 => "0.1".to_string(),
                2 => "1234567.891011".to_string(),
                3 => "-0.0".to_string(),
                _ => format!("{}.{}", i / 100, i % 100),
            };
            let qty = if i % 9 == 0 {
                "NULL".to_string()
            } else {
                (i as i64 - 5000).to_string()
            };
            vals.push(format!(
                "('2026-01-{:02} {:02}:{:02}:{:02}.{:06}', {}, {}, {})",
                1 + (i % 28),
                (i / 3600) % 24,
                (i / 60) % 60,
                i % 60,
                i * 137 % 1_000_000,
                sym,
                px,
                qty
            ));
        }
        // Batch the INSERT to keep the test quick.
        for chunk in vals.chunks(500) {
            engine
                .execute(&format!("INSERT INTO fuzz_t VALUES {}", chunk.join(", ")))
                .expect("seed");
        }
        let handle = engine.lookup_table("fuzz_t").expect("handle");
        let defs = handle.schema().to_vec();
        for fmt_sql in [
            "COPY fuzz_t TO STDOUT",
            "COPY fuzz_t TO STDOUT WITH (FORMAT csv, HEADER true)",
            "COPY fuzz_t TO STDOUT WITH (FORMAT binary)",
            "COPY fuzz_t TO STDOUT WITH (FORMAT csv)",
        ] {
            let spec = parse_copy_spec(fmt_sql).expect("out spec");
            let rs = match engine
                .execute("SELECT ts, sym, px, qty FROM fuzz_t ORDER BY ts")
                .expect("select")
            {
                crate::QueryResult::Rows(rs) => rs,
                other => panic!("{other:?}"),
            };
            assert!(rs.row_count() >= 8192, "bulk threshold not reached");
            let old = encode_copy_out(&spec, &defs, &rs.rows(), None).expect("encode rows");
            let new = encode_copy_out_rs(&spec, &defs, &rs, None).expect("encode rs bulk");
            assert_eq!(old.len(), new.len(), "{fmt_sql}: chunk count");
            assert_eq!(old, new, "{fmt_sql}: bulk bytes differ");
        }
    }

    #[test]
    fn copy_out_date_value_binary_uses_pg_day_count() {
        // A DATE-typed projection carries no storage column type, so COPY
        // sees a TIMESTAMP ColumnDef but a Value::Date. Binary must be the
        // PostgreSQL date's signed 4-byte days since 2000-01-01 (2024-01-01
        // is day 8766, independently computed), not an 8-byte zero.
        let ns = crate::sql::value::parse_date_ns("2024-01-01").expect("date");
        let def = ColumnDef::new("d".to_string(), ColumnType::Timestamp).expect("column def");
        let mut buf = Vec::new();
        encode_field_binary(&mut buf, &def, &Value::Date(ns));
        assert_eq!(buf.len(), 8);
        assert_eq!(&buf[0..4], &4i32.to_be_bytes());
        assert_eq!(&buf[4..8], &8_766i32.to_be_bytes());
        // NULL keeps the -1 length sentinel.
        let mut null_buf = Vec::new();
        encode_field_binary(&mut null_buf, &def, &Value::Null);
        assert_eq!(null_buf, (-1i32).to_be_bytes());
        // Text COPY renders the calendar day, never a timestamp.
        assert_eq!(Value::Date(ns).to_text().as_deref(), Some("2024-01-01"));
    }

    #[test]
    fn copy_out_timestamp_precision_does_not_truncate_when_opted_in() {
        let engine = fuzz_engine();
        engine
            .execute("INSERT INTO fuzz_t VALUES ('2026-12-11 10:00:00.123456789', 'AAPL', 1.5, 3)")
            .expect("seed");
        let handle = engine.lookup_table("fuzz_t").expect("handle");
        let defs = handle.schema().to_vec();
        let rs = match engine
            .execute("SELECT ts, sym, px, qty FROM fuzz_t")
            .expect("select")
        {
            crate::QueryResult::Rows(rs) => rs,
            other => panic!("{other:?}"),
        };
        let spec = parse_copy_spec("COPY fuzz_t TO STDOUT WITH (FORMAT csv)").unwrap();
        let default = encode_copy_out_rs(&spec, &defs, &rs, None).expect("default encode");
        let full = encode_copy_out_rs_precision(
            &spec,
            &defs,
            &rs,
            None,
            9,
            crate::sql::tz::IntervalStyle::Postgres,
        )
        .expect("full encode");
        let default_line = String::from_utf8(default[0].clone()).unwrap();
        let full_line = String::from_utf8(full[0].clone()).unwrap();
        assert!(
            default_line.starts_with("2026-12-11 10:00:00.123456,"),
            "{default_line}"
        );
        assert!(
            full_line.starts_with("2026-12-11 10:00:00.123456789,"),
            "{full_line}"
        );

        // Binary COPY OUT is protocol-fixed at microseconds and must be
        // byte-identical regardless of the text precision setting.
        let spec = parse_copy_spec("COPY fuzz_t TO STDOUT WITH (FORMAT binary)").unwrap();
        let default = encode_copy_out_rs(&spec, &defs, &rs, None).expect("default encode");
        let full = encode_copy_out_rs_precision(
            &spec,
            &defs,
            &rs,
            None,
            9,
            crate::sql::tz::IntervalStyle::Postgres,
        )
        .expect("full encode");
        assert_eq!(default, full);
    }

    #[test]
    fn copy_out_excludes_tombstoned_rows() {
        // COPY TO runs the engine SELECT (pg/mod.rs copy_out_response),
        // so rows hidden by a hand-built `.deleted` pointer must not
        // appear in the COPY payload either (§10.2 / task 4).
        use crate::partition::{
            current_layout_desc, live_generation_name, write_deleted_bitmap, DeletedBitmap,
            DeletedPointer,
        };
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let scan: Vec<i64>;
        {
            let engine = Engine::open(&root).expect("open disk engine");
            engine
                .execute("CREATE TABLE cp_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
                .expect("create");
            engine
                .execute(
                    "INSERT INTO cp_t VALUES \
                     ('2026-12-11 10:00:00', 'AAA', 111.0, 1), \
                     ('2026-12-11 10:00:01', 'AAA', 222.0, 2), \
                     ('2026-12-11 10:00:02', 'AAA', 333.0, 3), \
                     ('2026-12-11 10:00:03', 'AAA', 444.0, 4)",
                )
                .expect("seed");
            scan = text_rows(&engine, "SELECT px FROM cp_t ORDER BY ts")
                .iter()
                .map(|r| r[0].as_deref().unwrap().parse::<f64>().unwrap() as i64)
                .collect();
        }
        let deleted: Vec<usize> = scan
            .iter()
            .enumerate()
            .filter(|(_, v)| **v == 222)
            .map(|(i, _)| i)
            .collect();
        assert_eq!(deleted.len(), 1);
        let part_root = root.join("2026.12.11").join("cp_t");
        let mut bm = DeletedBitmap::new(4);
        bm.set(deleted[0]);
        write_deleted_bitmap(&part_root, 805, bm.as_bytes()).expect("write bitmap");
        DeletedPointer::from_bitmap(
            805,
            live_generation_name(&part_root),
            current_layout_desc(&part_root).expect("layout"),
            &bm,
        )
        .write_atomic(&part_root)
        .expect("write pointer");

        let engine = Engine::open(&root).expect("reopen with tombstones");
        let spec = parse_copy_spec("COPY cp_t TO STDOUT").expect("out spec");
        let defs = engine
            .lookup_table("cp_t")
            .expect("handle")
            .schema()
            .to_vec();
        let rs = match engine
            .execute("SELECT ts, sym, px, qty FROM cp_t ORDER BY ts")
            .expect("select")
        {
            crate::QueryResult::Rows(rs) => rs,
            other => panic!("{other:?}"),
        };
        assert_eq!(rs.row_count(), 3, "tombstoned row must not materialise");
        let chunks = encode_copy_out_rs(&spec, &defs, &rs, None).expect("encode copy out");
        let payload = String::from_utf8(chunks.concat()).expect("utf8 payload");
        assert!(payload.contains("111"), "live row kept:\n{payload}");
        assert!(payload.contains("333"), "live row kept:\n{payload}");
        assert!(payload.contains("444"), "live row kept:\n{payload}");
        assert!(
            !payload.contains("222"),
            "tombstoned row leaked:\n{payload}"
        );
    }

    #[test]
    fn copy_in_after_delete_survives_and_abort_keeps_tombstones() {
        // DELETE (task 5 executor) then COPY IN: copied rows land
        // at/after the physical end — beyond every DELETE snapshot
        // — so a copied row matching the deleted predicate is a
        // survivor, never tombstoned (§11/§12 COPY row). An aborted
        // COPY truncates only its own tail (start_row >= the
        // committed end) and must not resurrect deleted rows.
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = Arc::new(Engine::open(&root).expect("open disk engine"));
        engine
            .execute("CREATE TABLE cp_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO cp_t VALUES \
                 ('2026-12-11 10:00:00', 'AAA', 1.0, 10), \
                 ('2026-12-11 10:00:01', 'AAA', 2.0, 20), \
                 ('2026-12-11 10:00:02', 'AAA', 3.0, 30)",
            )
            .expect("seed");
        match engine.execute("DELETE FROM cp_t WHERE px = 2.0") {
            Ok(crate::QueryResult::Command { rows_affected, .. }) => {
                assert_eq!(rows_affected, 1)
            }
            other => panic!("delete: {other:?}"),
        }
        let scan = |e: &Engine| {
            text_rows(e, "SELECT px FROM cp_t ORDER BY ts")
                .iter()
                .map(|r| r[0].as_deref().unwrap().parse::<f64>().unwrap() as i64)
                .collect::<Vec<i64>>()
        };
        assert_eq!(scan(&engine), vec![1, 3]);

        // Committed COPY: the px=2 row is a NEW row (post-snapshot
        // position) and must survive the earlier tombstone.
        let mut state = make_state(engine.clone(), "COPY cp_t FROM STDIN", 2);
        state.feed(
            &engine,
            b"2026-12-11 10:00:03\tBBB\t2\t40\n2026-12-11 10:00:04\tBBB\t4\t50\n\\.\n",
        );
        assert_eq!(state.finish(&engine), 2);
        assert!(state.error.is_none(), "{:?}", state.error);
        assert_eq!(scan(&engine), vec![1, 3, 2, 4]);

        // Aborted COPY (row after the EOF marker): whole COPY is
        // discarded, deleted rows stay deleted.
        let mut bad = make_state(engine.clone(), "COPY cp_t FROM STDIN", 2);
        bad.feed(
            &engine,
            b"2026-12-11 10:00:05\tBBB\t2\t60\n\\.\n2026-12-11 10:00:06\tBBB\t9\t70\n",
        );
        assert_eq!(bad.finish(&engine), 0);
        assert!(bad.error.is_some(), "after-EOF COPY must error");
        assert_eq!(scan(&engine), vec![1, 3, 2, 4]);

        drop(engine);
        let engine = Engine::open(&root).expect("reopen");
        assert_eq!(
            scan(&engine),
            vec![1, 3, 2, 4],
            "committed COPY survivors and tombstones survive restart"
        );
    }

    // --- streaming COPY TO STDOUT ------------------------------------------

    /// Plan a simple SELECT exactly as the PG COPY OUT path does.
    fn select_plan(
        engine: &Arc<Engine>,
        sql: &str,
    ) -> (
        crate::sql::plan::SelectPlan,
        Arc<crate::sql::catalog::SymSnapshot>,
        i64,
    ) {
        let (stmt, extras) = engine.parse_one(sql).expect("parse");
        let cursor = Arc::new(std::sync::Mutex::new(crate::sql::ts_syntax::TsCursor::new(
            extras,
        )));
        let plan = crate::sql::plan::plan_statement(engine, &stmt, cursor.clone()).expect("plan");
        crate::sql::ts_syntax::lock_cursor(&cursor)
            .finish()
            .expect("cursor finish");
        match plan {
            crate::sql::plan::LogicalPlan::Select(qp) => match qp.as_ref() {
                crate::sql::plan::QueryPlan::Select(sel) => (
                    sel.as_ref().clone(),
                    engine.symbol_snapshot(),
                    crate::sql::value::now_ns(),
                ),
                other => panic!("not a single select: {other:?}"),
            },
            other => panic!("not a select: {other:?}"),
        }
    }

    #[test]
    fn copy_out_stream_byte_identical_all_column_types() {
        // Every column type (incl. NUMERIC and SERIAL), NULLs, two
        // partitions (one SEALed) and a tombstoned row. The streamed
        // bytes must equal the materialised encoder for every format,
        // header option and chunk size.
        // DELETE/SEAL are disk-table features; use a disk engine so the
        // snapshot path (and not the in-memory fallback) is exercised.
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
        engine
            .execute(
                "CREATE TABLE all_t (ts TIMESTAMP, b BOOLEAN, s SMALLINT, i INTEGER, \
                 l LONG, r REAL, f DOUBLE, sym SYMBOL, txt TEXT, n NUMERIC(12,3), id SERIAL) \
                 CLUSTER BY (sym)",
            )
            .expect("create all_t");
        engine
            .execute(
                "INSERT INTO all_t (ts,b,s,i,l,r,f,sym,txt,n) VALUES \
                 ('2026-12-11 10:00:00', TRUE, -1, 2, 3, 1.25, -2.5, 'A', 'x,y', 1.230), \
                 ('2026-12-11 10:00:01', FALSE, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL), \
                 ('2026-12-11 10:00:02', FALSE, 4, 5, 6, -0.0, 9.5, 'M,B', 'q\"z', -7.50)",
            )
            .expect("seed day 1");
        engine
            .execute(
                "INSERT INTO all_t (ts,b,s,i,l,r,f,sym,txt,n) VALUES \
                 ('2026-12-12 10:00:00', TRUE, 0, 1, 0, 0.0, 0.0, 'Z', '', 0.0), \
                 ('2026-12-12 10:00:01', FALSE, -9, -8, -7, -6.5, -5.25, 'A', 'tab\\there', 123.456)",
            )
            .expect("seed day 2");
        // A deleted row in an unsealed partition and a sealed partition
        // with a deleted row: both must be omitted identically.
        engine
            .execute("DELETE FROM all_t WHERE i = 5")
            .expect("delete day 1");
        engine
            .execute("SEAL TABLE all_t FOR DATE '2026-12-12'")
            .expect("seal day 2");
        engine
            .execute("DELETE FROM all_t WHERE i = -8")
            .expect("delete sealed");

        let handle = engine.lookup_table("all_t").expect("handle");
        let defs = handle.schema().to_vec();
        for select_sql in [
            "SELECT ts, b, s, i, l, r, f, sym, txt, n, id FROM all_t",
            "SELECT ts, sym, n, id FROM all_t WHERE i > 0 AND sym <> 'Z'",
        ] {
            let expected_rs = match engine.execute(select_sql).expect("select") {
                crate::QueryResult::Rows(rs) => rs,
                other => panic!("{other:?}"),
            };
            let (sel, dict, now_ns) = select_plan(&engine, select_sql);
            // Match the COPY OUT column list to the SELECT projection.
            let out_defs: Vec<ColumnDef> =
                if defs.len() == sel.projection.len() && select_sql.contains("ts, b, s") {
                    defs.clone()
                } else {
                    // Projection subset: types from the plan.
                    sel.output_names()
                        .into_iter()
                        .zip(sel.output_types())
                        .map(|(name, ty)| {
                            ColumnDef::new(
                                name,
                                match ty {
                                    crate::SqlType::Bool => ColumnType::Bool,
                                    crate::SqlType::Short => ColumnType::Short,
                                    crate::SqlType::Int => ColumnType::Int,
                                    crate::SqlType::Long => ColumnType::Long,
                                    crate::SqlType::Real => ColumnType::Real,
                                    crate::SqlType::Float => ColumnType::Float,
                                    crate::SqlType::Symbol
                                    | crate::SqlType::Text
                                    | crate::SqlType::Null => ColumnType::Symbol,
                                    crate::SqlType::Timestamp
                                    | crate::SqlType::Date
                                    | crate::SqlType::Time
                                    | crate::SqlType::TimestampTz => ColumnType::Timestamp,
                                    crate::SqlType::Interval => ColumnType::Symbol,
                                    crate::SqlType::Numeric(_) => ColumnType::Numeric,
                                    crate::SqlType::Uuid => ColumnType::Uuid,
                                    crate::SqlType::Json
                                    | crate::SqlType::Jsonb
                                    | crate::SqlType::TypedText(_, _)
                                    | crate::SqlType::Array(_) => ColumnType::Symbol,
                                },
                            )
                            .expect("def")
                        })
                        .collect()
                };

            for fmt_sql in [
                "COPY all_t TO STDOUT",
                "COPY all_t TO STDOUT WITH (FORMAT csv, HEADER true)",
                "COPY all_t TO STDOUT WITH (FORMAT csv)",
                "COPY all_t TO STDOUT WITH (FORMAT binary)",
            ] {
                let spec = parse_copy_spec(fmt_sql).expect("spec");
                let expected = encode_copy_out_rs(&spec, &out_defs, &expected_rs, None)
                    .expect("materialised encode")
                    .concat();
                for chunk_rows in [1usize, 3, 7, 1000] {
                    let mut scanner = crate::sql::exec::CopyOutScanner::new(
                        engine.clone(),
                        sel.clone(),
                        dict.clone(),
                        now_ns,
                        None,
                        chunk_rows,
                    )
                    .expect("scanner");
                    let mut prefix = copy_out_initial_prefix(&spec, &out_defs);
                    let mut actual: Vec<u8> = Vec::new();
                    let mut chunks = 0usize;
                    while let Some(rs) = scanner.next_chunk().expect("chunk") {
                        assert!(rs.row_count() <= chunk_rows, "bounded chunk");
                        for c in
                            encode_copy_out_stream_chunk(&spec, &out_defs, &rs, &mut prefix, None)
                                .expect("stream encode")
                        {
                            actual.extend_from_slice(&c);
                        }
                        chunks += 1;
                    }
                    if !prefix.is_empty() {
                        actual.extend_from_slice(&prefix);
                    }
                    assert_eq!(
                        actual, expected,
                        "{fmt_sql} / {select_sql} / chunk_rows={chunk_rows} ({chunks} chunks)"
                    );
                }
            }
        }
    }

    #[test]
    fn copy_out_stream_snapshot_survives_concurrent_writes_and_ddl() {
        // Once the scanner has acquired its partition snapshots, a
        // concurrent INSERT/DELETE/SEAL/ALTER must neither change the
        // streamed bytes nor break the scan.
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
        engine
            .execute("CREATE TABLE snap_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO snap_t VALUES \
                 ('2026-12-11 10:00:00', 'A', 1.0), \
                 ('2026-12-11 10:00:01', 'B', 2.0)",
            )
            .expect("seed");

        let select_sql = "SELECT ts, sym, px FROM snap_t";
        let expected_rs = match engine.execute(select_sql).expect("select") {
            crate::QueryResult::Rows(rs) => rs,
            other => panic!("{other:?}"),
        };
        let spec = parse_copy_spec("COPY snap_t TO STDOUT").expect("spec");
        let defs = engine
            .lookup_table("snap_t")
            .expect("handle")
            .schema()
            .to_vec();
        let expected = encode_copy_out_rs(&spec, &defs, &expected_rs, None)
            .expect("encode")
            .concat();
        let (sel, dict, now_ns) = select_plan(&engine, select_sql);
        let mut scanner =
            crate::sql::exec::CopyOutScanner::new(engine.clone(), sel, dict, now_ns, None, 1)
                .expect("scanner");

        // All of these publish after the snapshot was pinned.
        engine
            .execute("INSERT INTO snap_t VALUES ('2026-12-11 10:00:02', 'C', 3.0)")
            .expect("concurrent insert");
        engine
            .execute("DELETE FROM snap_t WHERE px = 1.0")
            .expect("concurrent delete");
        engine
            .execute("SEAL TABLE snap_t FOR DATE '2026-12-11'")
            .expect("concurrent seal");
        engine
            .execute("ALTER TABLE snap_t ADD COLUMN extra LONG DEFAULT 0")
            .expect("concurrent alter");
        engine
            .execute("INSERT INTO snap_t VALUES ('2026-12-11 10:00:03', 'D', 4.0, 9)")
            .expect("insert into new schema");

        let mut prefix = copy_out_initial_prefix(&spec, &defs);
        let mut actual = Vec::new();
        while let Some(rs) = scanner.next_chunk().expect("chunk after DDL") {
            for c in encode_copy_out_stream_chunk(&spec, &defs, &rs, &mut prefix, None)
                .expect("encode after DDL")
            {
                actual.extend_from_slice(&c);
            }
        }
        if !prefix.is_empty() {
            actual.extend_from_slice(&prefix);
        }
        assert_eq!(actual, expected, "snapshot must be stable across DDL");
    }

    #[test]
    fn copy_out_stream_survives_ddl_before_later_partitions_are_read() {
        // Columns of a partition not yet reached are not mapped yet;
        // removing its files must not break the running COPY.
        for ddl in [
            "ALTER TABLE t DROP COLUMN px",
            "ALTER TABLE t ALTER COLUMN qty TYPE DOUBLE",
            "SEAL TABLE t",
            "DROP TABLE t",
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
            engine
                .execute(
                    "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) \
                     CLUSTER BY (sym)",
                )
                .expect("create");
            engine
                .execute(
                    "INSERT INTO t VALUES ('2026-12-09 10:00:00', 'A', 1.0, 1), \
                     ('2026-12-10 10:00:00', 'B', 2.0, 2), \
                     ('2026-12-11 10:00:00', 'C', 3.0, 3)",
                )
                .expect("seed");
            let (sel, dict, now_ns) = select_plan(&engine, "SELECT ts, sym, px, qty FROM t");
            let mut scanner =
                crate::sql::exec::CopyOutScanner::new(engine.clone(), sel, dict, now_ns, None, 1)
                    .expect("scanner");
            let mut rows = scanner
                .next_chunk()
                .expect("first")
                .expect("row")
                .row_count();
            engine.execute(ddl).expect(ddl);
            loop {
                match scanner.next_chunk() {
                    Ok(Some(rs)) => rows += rs.row_count(),
                    Ok(None) => break,
                    Err(e) => panic!("after {ddl}: {e}"),
                }
            }
            assert_eq!(rows, 3, "after {ddl}");
        }
    }

    #[test]
    fn subscribe_spec_parses_and_rejects_bad_options() {
        let spec = parse_copy_spec(
            "COPY (SELECT * FROM trades WHERE sym IN ('A','C')) TO STDOUT \
             WITH (FORMAT binary, SUBSCRIBE, FROM_SEQ 4210, FROM_ORDINAL 3)",
        )
        .expect("subscribe spec");
        assert_eq!(spec.format, CopyFormat::Binary);
        assert_eq!(spec.direction, CopyDirection::Out);
        assert_eq!(
            spec.subscribe,
            Some(SubscribeSpec {
                from_seq: Some(4210),
                from_ordinal: 3,
            })
        );

        // Shorthand: all columns, no cursor.
        let spec = parse_copy_spec("COPY trades TO STDOUT WITH (SUBSCRIBE)").expect("shorthand");
        assert_eq!(
            spec.subscribe,
            Some(SubscribeSpec {
                from_seq: None,
                from_ordinal: 0,
            })
        );

        // FROM_SEQ without SUBSCRIBE, negative/non-numeric cursor, and
        // SUBSCRIBE on FROM STDIN are all rejected.
        assert!(parse_copy_spec("COPY t TO STDOUT WITH (FROM_SEQ 5)").is_err());
        assert!(parse_copy_spec("COPY t TO STDOUT WITH (SUBSCRIBE, FROM_SEQ -1)").is_err());
        assert!(parse_copy_spec("COPY t TO STDOUT WITH (SUBSCRIBE, FROM_ORDINAL abc)").is_err());
        let err = parse_copy_spec("COPY t FROM STDIN WITH (SUBSCRIBE)").unwrap_err();
        assert_eq!(err.code, "0A000");
    }

    #[test]
    fn copy_out_query_spec_parses_nested_parens_and_quotes() {
        let spec = parse_copy_spec(
            "COPY (SELECT ts, sym FROM t WHERE x IN (1,2) AND s = ')') \
             TO STDOUT WITH (FORMAT csv)",
        )
        .expect("query spec");
        assert_eq!(
            spec.query.as_deref(),
            Some("SELECT ts, sym FROM t WHERE x IN (1,2) AND s = ')'")
        );
        assert!(spec.table.is_empty());
        assert_eq!(spec.direction, CopyDirection::Out);
        assert_eq!(spec.format, CopyFormat::Csv);
        assert!(parse_copy_spec("COPY (SELECT 1) FROM STDIN").is_err());
    }

    #[test]
    fn copy_out_stream_rejects_full_result_queries_and_honours_cancel() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
        engine
            .execute("CREATE TABLE q_t (ts TIMESTAMP, px DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO q_t VALUES ('2026-12-11 10:00:00', 1.0)")
            .expect("seed");
        let (ordered, _, _) = select_plan(&engine, "SELECT px FROM q_t ORDER BY px");
        assert!(!crate::sql::exec::CopyOutScanner::supports(&ordered));
        let (simple, dict, now) = select_plan(&engine, "SELECT px FROM q_t WHERE px > 0");
        assert!(crate::sql::exec::CopyOutScanner::supports(&simple));

        let token = Arc::new(crate::CancelToken::new());
        token.cancel();
        let mut scanner = crate::sql::exec::CopyOutScanner::new(
            engine.clone(),
            simple,
            dict,
            now,
            Some(token),
            1,
        )
        .expect("scanner");
        assert!(scanner.next_chunk().is_err(), "cancelled COPY must stop");

        // Empty result still produces no chunks.
        let (empty, dict, now) = select_plan(&engine, "SELECT px FROM q_t WHERE px > 100");
        let mut scanner =
            crate::sql::exec::CopyOutScanner::new(engine.clone(), empty, dict, now, None, 1)
                .expect("scanner");
        assert!(scanner.next_chunk().expect("empty").is_none());

        // An already-expired statement timeout stops before any byte.
        let (simple, dict, now) = select_plan(&engine, "SELECT px FROM q_t");
        let expired = Arc::new(crate::CancelToken::with_timeout(std::time::Duration::ZERO));
        let mut scanner = crate::sql::exec::CopyOutScanner::new(
            engine.clone(),
            simple,
            dict,
            now,
            Some(expired),
            1,
        )
        .expect("scanner");
        assert!(scanner.next_chunk().is_err(), "statement timeout must stop");
    }
}
