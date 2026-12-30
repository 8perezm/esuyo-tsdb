use super::*;

pub(crate) struct TextParser {
    pub(super) pending: Vec<u8>,
    pub(super) header_pending: bool,
    pub(super) finished: bool,
}

/// Row-terminator style of a CSV stream. PostgreSQL requires one
/// consistent style per COPY: the first unquoted row terminator fixes
/// it, and a terminator of another style is an error ("unquoted
/// carriage return found in data" / "unquoted newline found in
/// data", 22P04) — oracle-probed for LF/CRLF/CR mixes.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum EolStyle {
    Lf,
    Crlf,
    Cr,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CsvState {
    StartField,
    Unquoted,
    Quoted,
    QuotedEscape,
    QuoteSeen,
    AfterQuote,
}

pub(crate) struct CsvParser {
    pub(super) state: CsvState,
    pub(super) field: Vec<u8>,
    /// Recycled field buffers (Phase 7d item 4): previously all
    /// but one field buffer per row were dropped and reallocated
    /// every row (3 allocs/row for a 4-column row).
    pub(super) pool: Vec<Vec<u8>>,
    pub(super) field_quoted: bool,
    pub(super) row: Vec<(Vec<u8>, bool)>,
    pub(super) header_pending: bool,
    pub(super) skip_lf: bool,
    /// First row-terminator style seen (see [`EolStyle`]).
    pub(super) eol_style: Option<EolStyle>,
    /// A CR row terminator was the last byte of a chunk: whether it
    /// was a bare CR or half of a CRLF is decided by the next byte
    /// (or EOF, for a bare CR), which also settles the style check.
    pub(super) cr_pending: bool,
    /// A lone `\.` line ended the COPY (#597): psql 16 sends the
    /// end-of-data marker as CopyData in CSV format too (psql 18+
    /// strips it client-side), and PostgreSQL 16's server accepted
    /// it as EOF there. Data after it is 22P04, as in text format.
    pub(super) finished: bool,
}

// --- text -------------------------------------------------------------------

/// Unescape one raw text field; the bool reports whether a `\.`
/// token was consumed (an embedded end-of-copy marker, which the
/// caller rejects — PostgreSQL 22P04).
fn unescape_text_field(field: &str) -> Result<(String, bool), ErrorInfo> {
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
    // Escapes decode to BYTES (#246), not code points: `\xC3\xA9`
    // is the two bytes of 'é', `\777` is byte 0xFF. The assembled
    // field is then validated as UTF8 as a whole, exactly as
    // PostgreSQL does — an invalid sequence is 22021, and escapes
    // that are ordinary ASCII decode exactly as before. Only
    // backslash-bearing fields take this path.
    // Byte scan (the field is valid UTF8 already): runs without a
    // backslash copy straight through as one slice; escape targets
    // are inspected as bytes (hex/octal digits are ASCII), and a
    // literal-other escape copies the whole UTF8 char that follows
    // the backslash.
    let b = field.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(field.len());
    let mut dot_marker = false;
    let mut i = 0usize;
    while i < b.len() {
        if b[i] != b'\\' {
            let start = i;
            while i < b.len() && b[i] != b'\\' {
                i += 1;
            }
            out.extend_from_slice(&b[start..i]);
            continue;
        }
        i += 1;
        let Some(&e) = b.get(i) else {
            out.push(b'\\');
            break;
        };
        i += 1;
        match e {
            b'b' => out.push(8),
            b'f' => out.push(12),
            b'n' => out.push(b'\n'),
            b'r' => out.push(b'\r'),
            b't' => out.push(b'\t'),
            b'v' => out.push(11),
            b'\\' => out.push(b'\\'),
            b'.' => {
                dot_marker = true;
                out.push(b'.');
            }
            b'x' => {
                let mut val: u32 = 0;
                let mut digits = 0usize;
                for _ in 0..2 {
                    match b.get(i).copied().and_then(|c| (c as char).to_digit(16)) {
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
                    out.push(b'x');
                } else {
                    out.push(val as u8);
                }
            }
            c @ b'0'..=b'7' => {
                let mut val: u32 = (c - b'0') as u32;
                for _ in 0..2 {
                    match b.get(i) {
                        Some(nc @ b'0'..=b'7') => {
                            val = val * 8 + (nc - b'0') as u32;
                            i += 1;
                        }
                        _ => break,
                    }
                }
                // Octal escapes wrap into a single byte: \777 -> 0xFF.
                out.push(val as u8);
            }
            _ => {
                // Literal-other: copy the escaped char's full UTF8
                // bytes (the char starts at i-1; its length comes
                // from the leading byte).
                let start = i - 1;
                let len = match b[start] {
                    0x00..=0x7F => 1,
                    0xC0..=0xDF => 2,
                    0xE0..=0xEF => 3,
                    _ => 4,
                };
                out.extend_from_slice(&b[start..start + len]);
                i = start + len;
            }
        }
    }
    let s = String::from_utf8(out).map_err(|_| utf8_err())?;
    Ok((s, dot_marker))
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
                    let (unescaped, _) = unescape_text_field(field)?;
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
                let (unescaped, dot_marker) = unescape_text_field(field)?;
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
                let (unescaped, _) = unescape_text_field(field)?;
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
    pub(super) fn feed(&mut self, data: &[u8], state: &mut CopyInState) -> Result<(), ErrorInfo> {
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

    pub(super) fn finish(&mut self, state: &mut CopyInState) -> Result<(), ErrorInfo> {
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

    /// True when the completed row is exactly the unquoted `\.`
    /// end-of-data marker (#597). A quoted `"\."`, a `\.` in any
    /// field of a multi-field row, or `\\.` is ordinary data, as
    /// in text format.
    fn is_end_marker(&self) -> bool {
        self.row.len() == 1 && !self.row[0].1 && self.row[0].0.as_slice() == b"\\."
    }

    fn end_row(&mut self, state: &mut CopyInState) -> Result<(), ErrorInfo> {
        state.line_no += 1;
        self.end_field();
        if self.is_end_marker() {
            self.clear_row_buffers();
            if self.header_pending && state.spec.header_match {
                // EOF where the header line should be (text-format
                // behaviour): no header at all.
                return check_header_fields(state, &[]);
            }
            self.finished = true;
            return Ok(());
        }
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

    pub(super) fn feed(&mut self, data: &[u8], state: &mut CopyInState) -> Result<(), ErrorInfo> {
        if self.finished {
            return if data.is_empty() {
                Ok(())
            } else {
                Err(after_eof_err())
            };
        }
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
            // A `\.` marker ended an earlier row in this chunk:
            // anything left (beyond the CRLF pairing LF consumed
            // above) is data after EOF.
            if self.finished {
                return Err(after_eof_err());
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

    pub(super) fn finish(&mut self, state: &mut CopyInState) -> Result<(), ErrorInfo> {
        if self.finished {
            return Ok(());
        }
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
