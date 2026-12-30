use crate::types::ColumnDef;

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

/// `FORCE_QUOTE` (#246): `*` forces every column, a name list forces
/// only the named output columns. CSV COPY TO only (validated at
/// parse completion); unknown names are rejected at encode time
/// when the output column definitions are known (42703).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ForceQuote {
    All,
    Columns(Vec<String>),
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
    /// `FORCE_QUOTE` option (#246); `None` when absent.
    pub force_quote: Option<ForceQuote>,
    pub header: bool,
    /// `HEADER match`: the header line must exactly match the target
    /// column names (in number and order), as in PostgreSQL.
    pub header_match: bool,
    /// `SUBSCRIBE` turns the COPY-out into a long-lived commit-following
    /// feed (PUBSUB design §4.1). `None` for a normal bounded COPY.
    pub subscribe: Option<SubscribeSpec>,
}

impl CopySpec {
    /// Whether output column `name` is forced into quotes by
    /// `FORCE_QUOTE` (#246). Header names are never forced.
    pub(crate) fn force_quotes_column(&self, name: &str) -> bool {
        match &self.force_quote {
            Some(ForceQuote::All) => true,
            Some(ForceQuote::Columns(names)) => names.iter().any(|n| n == name),
            None => false,
        }
    }

    /// PostgreSQL's 42703 message for an unknown FORCE_QUOTE name:
    /// relation-scoped for `COPY table`, bare for `COPY (query)`.
    pub(crate) fn force_quote_unknown_message(&self, name: &str) -> String {
        if self.query.is_some() {
            format!("column \"{name}\" does not exist")
        } else {
            format!(
                "column \"{name}\" of relation \"{}\" does not exist",
                self.table
            )
        }
    }

    /// First `FORCE_QUOTE` name that is not an output column, if any
    /// (PostgreSQL rejects it with 42703 at execution).
    pub(crate) fn unknown_force_quote_column(&self, defs: &[ColumnDef]) -> Option<String> {
        match &self.force_quote {
            Some(ForceQuote::Columns(names)) => names
                .iter()
                .find(|n| !defs.iter().any(|d| &d.name == *n))
                .cloned(),
            _ => None,
        }
    }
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
    pub(super) pos: usize,
    /// Spelling (original case) of the word most recently returned by
    /// `word()`, for PostgreSQL-style `syntax error at or near "X"`
    /// messages, which quote the token as written.
    last_word_raw: String,
}

impl<'a> SpecCursor<'a> {
    pub(super) fn new(sql: &'a str) -> Self {
        SpecCursor {
            b: sql.as_bytes(),
            pos: 0,
            last_word_raw: String::new(),
        }
    }
    pub(super) fn peek(&self) -> Option<u8> {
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
                self.last_word_raw = raw.to_string();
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
                let raw = std::str::from_utf8(&self.b[start..self.pos]).ok()?;
                self.last_word_raw = raw.to_string();
                Some(raw.to_ascii_lowercase())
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
        force_quote: None,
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
    // A bare old-style format option (CSV/BINARY) ends PostgreSQL's
    // grammar for a following option group: `... BINARY WITH (...)`
    // is a syntax error at WITH (42601, probed on PG 18.7).
    let mut bare_format_seen = false;

    // Option list: optional WITH/WITHOUT, then either a parenthesised
    // comma list or old-style bare options.
    loop {
        cur.skip_ws();
        match cur.peek() {
            None | Some(b';') => break,
            Some(b'(') => {
                if bare_format_seen {
                    return Err(spec_err("42601", "syntax error at or near \"(\""));
                }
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
                        &mut bare_format_seen,
                    )?;
                }
            }
            Some(_) => {
                if cur.word_is("with") {
                    if bare_format_seen {
                        let tok = cur.last_word_raw.clone();
                        return Err(spec_err(
                            "42601",
                            format!("syntax error at or near \"{tok}\""),
                        ));
                    }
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
                    &mut bare_format_seen,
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
    // DELIMITER validation (part 1), PG 18.7 order (oracle-probed):
    // binary mode first, then NUL, then LF/CR (22023, #253), then
    // the text-format banned set ('.', '\\', digits, a-z —
    // characters ambiguous with COPY text escapes or the `\.`
    // marker). These run before the CSV defaults and the
    // quote==delimiter check (PG reports the newline error first);
    // the NULL-specification rule (part 2, below) needs the final
    // NULL string. Validation runs on the final spec, so option
    // order does not matter.
    if spec.format == CopyFormat::Binary && delimiter_set {
        return Err(spec_err("42601", "cannot specify DELIMITER in BINARY mode"));
    }
    if delimiter_set && spec.delimiter == "\0" {
        return Err(spec_err(
            "22021",
            "invalid byte sequence for encoding \"UTF8\": 0x00",
        ));
    }
    if delimiter_set && (spec.delimiter == "\n" || spec.delimiter == "\r") {
        return Err(spec_err(
            "22023",
            "COPY delimiter cannot be newline or carriage return",
        ));
    }
    if spec.format == CopyFormat::Text && delimiter_set {
        let c = spec.delimiter.chars().next().unwrap_or('\t');
        if c == '.' || c == '\\' || c.is_ascii_digit() || c.is_ascii_lowercase() {
            return Err(spec_err(
                "22023",
                format!("COPY delimiter cannot be \"{c}\""),
            ));
        }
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
    // DELIMITER validation (part 2): the NULL-specification rule
    // (all formats: the delimiter must not appear in the NULL
    // string, which is also why the default text NULL `\N` refuses
    // DELIMITER 'N'). Runs after the CSV defaults so the final
    // NULL string and delimiter are both known.
    if spec
        .delimiter
        .chars()
        .next()
        .is_some_and(|c| spec.null_str.contains(c))
    {
        return Err(spec_err(
            "22023",
            "COPY delimiter character must not appear in the NULL specification",
        ));
    }
    // FORCE_QUOTE is CSV-only and COPY-TO-only (#246); the bare-word
    // and duplicate-name errors fire earlier, in the option parser.
    if spec.force_quote.is_some() {
        if spec.format != CopyFormat::Csv {
            return Err(spec_err("0A000", "COPY FORCE_QUOTE requires CSV mode"));
        }
        if spec.direction == CopyDirection::In {
            return Err(spec_err(
                "0A000",
                "COPY FORCE_QUOTE cannot be used with COPY FROM",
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
    bare_format_seen: &mut bool,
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
                    // PG 18.7: 22023 `COPY format "bogus" not recognized`.
                    return Err(spec_err(
                        "22023",
                        format!("COPY format \"{other}\" not recognized"),
                    ));
                }
            };
        }
        "csv" => {
            spec.format = CopyFormat::Csv;
            *bare_format_seen = true;
        }
        // Legacy bare spelling (`COPY t FROM STDIN BINARY`), sent by
        // pgx's CopyFrom (#604). PostgreSQL's grammar has CSV and
        // BINARY as old-style options, but not TEXT: a bare TEXT is a
        // syntax error, matching oracle-probed PG 18.7 (`syntax error
        // at or near "TEXT"`, 42601).
        "binary" => {
            spec.format = CopyFormat::Binary;
            *bare_format_seen = true;
        }
        "text" => {
            let tok = cur.last_word_raw.clone();
            return Err(spec_err(
                "42601",
                format!("syntax error at or near \"{tok}\""),
            ));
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
        "force_quote" => {
            // PG grammar: `FORCE_QUOTE (name [, ...])` or
            // `FORCE_QUOTE *`. A bare word is 22023 at parse time
            // (before the CSV/FROM checks); an empty list is a
            // syntax error; a repeated name is 42701. Names may be
            // bare words, quoted identifiers or string literals.
            cur.skip_ws();
            if cur.peek() == Some(b'=') {
                cur.pos += 1;
                cur.skip_ws();
            }
            if cur.peek() == Some(b'*') {
                cur.pos += 1;
                spec.force_quote = Some(ForceQuote::All);
            } else if cur.peek() == Some(b'(') {
                cur.pos += 1;
                let mut names: Vec<String> = Vec::new();
                loop {
                    cur.skip_ws();
                    if cur.peek() == Some(b')') && names.is_empty() {
                        return Err(spec_err("42601", "syntax error at or near \")\""));
                    }
                    let name = match cur.peek() {
                        Some(b'\'') => cur.string_literal(),
                        _ => cur.word(),
                    }
                    .ok_or_else(|| spec_err("42601", "expected column name in FORCE_QUOTE"))?;
                    if names.contains(&name) {
                        return Err(spec_err(
                            "42701",
                            format!("column \"{name}\" specified more than once"),
                        ));
                    }
                    names.push(name);
                    cur.skip_ws();
                    match cur.peek() {
                        Some(b',') => cur.pos += 1,
                        Some(b')') => {
                            cur.pos += 1;
                            break;
                        }
                        _ => {
                            return Err(spec_err(
                                "42601",
                                "expected ',' or ')' in FORCE_QUOTE list",
                            ))
                        }
                    }
                }
                spec.force_quote = Some(ForceQuote::Columns(names));
            } else {
                return Err(spec_err(
                    "22023",
                    "argument to option \"force_quote\" must be a list of column names",
                ));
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
