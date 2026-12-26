use super::*;

pub(super) struct FastCursor<'a> {
    pub(super) b: &'a [u8],
    pub(super) pos: usize,
    pub(super) seq_param: usize,
    pub(super) saw_q: bool,
    pub(super) saw_dollar: bool,
    pub(super) max_dollar: usize,
}

impl<'a> FastCursor<'a> {
    pub(super) fn new(sql: &'a str) -> Self {
        FastCursor {
            b: sql.as_bytes(),
            pos: 0,
            seq_param: 0,
            saw_q: false,
            saw_dollar: false,
            max_dollar: 0,
        }
    }

    pub(super) fn peek(&self) -> Option<u8> {
        self.b.get(self.pos).copied()
    }

    fn peek_at(&self, off: usize) -> Option<u8> {
        self.b.get(self.pos + off).copied()
    }

    pub(super) fn skip_ws(&mut self) {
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

    pub(super) fn word(&mut self) -> Option<String> {
        self.skip_ws();
        match self.peek()? {
            b'"' => {
                self.pos += 1;
                let mut out = String::new();
                let start = self.pos;
                // collect raw slice then unescape "" -> "
                let mut raw_end = self.pos;
                while raw_end < self.b.len() && self.b[raw_end] != b'"' {
                    raw_end += 1;
                }
                if raw_end >= self.b.len() {
                    return None;
                }
                let raw = std::str::from_utf8(&self.b[start..raw_end]).ok()?;
                out.push_str(&raw.replace("\"\"", "\""));
                self.pos = raw_end + 1;
                Some(out)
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
                        .to_string(),
                )
            }
            _ => None,
        }
    }

    pub(super) fn word_is(&mut self, want: &str) -> bool {
        let save = self.pos;
        match self.word() {
            Some(w) if w.eq_ignore_ascii_case(want) => true,
            _ => {
                self.pos = save;
                false
            }
        }
    }

    /// Plain `'...'` string (already positioned at the opening quote).
    /// A string with no doubled quotes borrows its bytes from the
    /// statement; only `''` doubling needs an owned, unescaped copy.
    fn plain_string(&mut self) -> Option<FastText> {
        if self.peek() != Some(b'\'') {
            return None;
        }
        self.pos += 1;
        let start = self.pos;
        // Scan once for the closing quote and any `''` doubling.
        let end;
        let mut doubled = false;
        loop {
            match self.peek()? {
                b'\'' => {
                    if self.peek_at(1) == Some(b'\'') {
                        doubled = true;
                        self.pos += 2;
                        continue;
                    }
                    end = self.pos;
                    self.pos += 1;
                    break;
                }
                _ => self.pos += 1,
            }
        }
        std::str::from_utf8(&self.b[start..end]).ok()?;
        if !doubled {
            return Some(FastText::Borrowed(start, end));
        }
        // Rare path: rebuild with `''` -> `'`.
        let out = String::from_utf8_lossy(&self.b[start..end]).replace("''", "'");
        Some(FastText::Owned(out))
    }

    /// `E'...'` string with backslash escapes (positioned just after `E`).
    fn escape_string(&mut self) -> Option<FastText> {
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
                    return Some(FastText::Owned(out));
                }
                b'\\' => {
                    let e = self.peek()?;
                    self.pos += 1;
                    match e {
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'\\' => out.push('\\'),
                        b'\'' => out.push('\''),
                        b'"' => out.push('"'),
                        b'x' => {
                            let mut val: u32 = 0;
                            let mut n = 0;
                            while n < 2 {
                                match self.peek().and_then(|c| (c as char).to_digit(16)) {
                                    Some(d) => {
                                        val = val * 16 + d;
                                        self.pos += 1;
                                        n += 1;
                                    }
                                    None => break,
                                }
                            }
                            out.push(char::from_u32(val).unwrap_or('\u{fffd}'));
                        }
                        b'u' => {
                            let mut val: u32 = 0;
                            for _ in 0..4 {
                                let d = self.peek()?;
                                let d = (d as char).to_digit(16)?;
                                val = val * 16 + d;
                                self.pos += 1;
                            }
                            out.push(char::from_u32(val).unwrap_or('\u{fffd}'));
                        }
                        b'U' => {
                            let mut val: u32 = 0;
                            for _ in 0..8 {
                                let d = self.peek()?;
                                let d = (d as char).to_digit(16)?;
                                val = val * 16 + d;
                                self.pos += 1;
                            }
                            out.push(char::from_u32(val).unwrap_or('\u{fffd}'));
                        }
                        b'0'..=b'7' => {
                            let mut val: u32 = (e - b'0') as u32;
                            for _ in 0..2 {
                                match self.peek() {
                                    Some(c @ b'0'..=b'7') => {
                                        val = val * 8 + (c - b'0') as u32;
                                        self.pos += 1;
                                    }
                                    _ => break,
                                }
                            }
                            out.push(char::from_u32(val).unwrap_or('\u{fffd}'));
                        }
                        _other => {
                            // Decode one UTF-8 char starting at `_other`.
                            let s = std::str::from_utf8(&self.b[self.pos - 1..]).ok()?;
                            let ch = s.chars().next()?;
                            self.pos += ch.len_utf8() - 1;
                            out.push(ch);
                        }
                    }
                }
                _ => {
                    // push the full UTF-8 char
                    let s = std::str::from_utf8(&self.b[self.pos - 1..]).ok()?;
                    let ch = s.chars().next()?;
                    self.pos += ch.len_utf8() - 1;
                    out.push(ch);
                }
            }
        }
    }

    /// Cheap, allocation-free mirror of `Decimal::parse`'s lexical and
    /// overflow guards. `raw` has already had PG16 `_` separators removed
    /// by [`Self::number`] and contains no whitespace or specials. A
    /// literal rejected here would also be rejected by the N5 numeric
    /// path, so the float fast path must reject it too (and fall back to
    /// `Decimal::parse` for the very same error).
    fn numeric_literal_is_valid(raw: &str) -> bool {
        let b = raw.as_bytes();
        let mut i = usize::from(matches!(b.first(), Some(b'+') | Some(b'-')));
        let mut digits = 0usize;
        let mut mag = 0usize;
        let mut leading = true;
        let mut dot = false;
        let mut frac = 0i64;
        while i < b.len() {
            match b[i] {
                c @ b'0'..=b'9' => {
                    digits += 1;
                    if c != b'0' {
                        leading = false;
                    }
                    if !leading {
                        mag += 1;
                    }
                    if dot {
                        frac += 1;
                    }
                    i += 1;
                }
                b'.' if !dot => {
                    dot = true;
                    i += 1;
                }
                b'e' | b'E' => break,
                _ => return false,
            }
        }
        if digits == 0 || digits > MAX_COEFF_DIGITS {
            return false;
        }
        let mut exp = 0i64;
        if i < b.len() {
            i += 1; // e / E
            let eneg = i < b.len() && b[i] == b'-';
            if i < b.len() && matches!(b[i], b'+' | b'-') {
                i += 1;
            }
            let start = i;
            let mut v = 0i64;
            while i < b.len() && b[i].is_ascii_digit() {
                match v
                    .checked_mul(10)
                    .and_then(|x| x.checked_add(i64::from(b[i] - b'0')))
                {
                    Some(x) => v = x,
                    None => return false,
                }
                i += 1;
            }
            if i == start || i != b.len() {
                return false;
            }
            exp = if eneg { -v } else { v };
        }
        // A hostile exponent up to i64::MAX can make `frac - exp` (and the
        // adjusted-magnitude count below) overflow i64; reject instead of
        // panicking in debug builds. Mirror `Decimal::parse`'s guards.
        let scale = match frac.checked_sub(exp) {
            Some(s) => s,
            None => return false,
        };
        if !(i32::MIN as i64..=i32::MAX as i64).contains(&scale) || scale.max(0) > i16::MAX as i64 {
            return false;
        }
        match (mag as i64).checked_sub(scale) {
            Some(before) => before <= MAX_DIGITS_BEFORE_POINT,
            None => false,
        }
    }

    /// Parse a literal straight to f64 when the target column is
    /// DOUBLE/REAL. `Decimal::to_f64` is bit-identical to `str::parse`
    /// for every literal that passes [`Self::numeric_literal_is_valid`]
    /// (asserted by `decimal::tests::to_f64_is_bit_identical_to_str_parse`),
    /// so this skips the `Decimal` allocation without changing a bit —
    /// with one deliberate exception: a bare numeric zero is unsigned
    /// (`-0.0` stores as `+0.0`, exactly as PostgreSQL's numeric-to-
    /// float8 assignment cast canonicalises negative zero, while a
    /// *string* `'-0'` cast goes through the text parse and keeps its
    /// sign). Only a literal whose mantissa digits are all zero is a
    /// numeric zero; a nonzero literal that underflows to zero keeps
    /// the sign `str::parse` produced (PostgreSQL errors 22003 there;
    /// esuyo's leniency is pre-existing). Mirrors `Decimal::to_f64`'s
    /// zero arm (zero coefficient converts to `+0.0`).
    pub(super) fn float_number(raw: &str) -> Option<f64> {
        if !Self::numeric_literal_is_valid(raw) {
            return None;
        }
        let f = raw.parse::<f64>().ok()?;
        if f == 0.0 && Self::mantissa_all_zero(raw) {
            Some(0.0)
        } else {
            Some(f)
        }
    }

    /// True when the literal's mantissa (the part before any exponent)
    /// contains only `0` digits (and sign/dot/underscore decoration),
    /// i.e. the literal denotes numeric zero.
    fn mantissa_all_zero(raw: &str) -> bool {
        let mantissa = raw
            .split(['e', 'E'])
            .next()
            .unwrap_or(raw)
            .trim_start_matches(['+', '-']);
        // `numeric_literal_is_valid` has already screened the shape,
        // so a digit must be present.
        mantissa
            .bytes()
            .all(|b| b == b'0' || b == b'.' || b == b'_')
            && mantissa.bytes().any(|b| b.is_ascii_digit())
    }

    fn number(&mut self) -> Option<FastValue> {
        let start = self.pos;
        if matches!(self.peek(), Some(b'+') | Some(b'-')) {
            self.pos += 1;
        }
        let mut is_float = false;
        let mut saw_digit = false;
        while let Some(c) = self.peek() {
            match c {
                b'0'..=b'9' => {
                    saw_digit = true;
                    self.pos += 1;
                }
                b'_' => self.pos += 1,
                b'.' => {
                    is_float = true;
                    self.pos += 1;
                }
                b'e' | b'E' => {
                    is_float = true;
                    self.pos += 1;
                    if matches!(self.peek(), Some(b'+') | Some(b'-')) {
                        self.pos += 1;
                    }
                }
                _ => break,
            }
        }
        if !saw_digit {
            return None;
        }
        let raw: String = std::str::from_utf8(&self.b[start..self.pos])
            .ok()?
            .chars()
            .filter(|c| *c != '_')
            .collect();
        // N5 / D4: in-range integers stay `Long`; a bare decimal or
        // exponent literal is numeric. Its final type is decided once the
        // target column is known (`resolve_fast_numbers`): a DOUBLE/REAL
        // column parses straight to f64, which skips building a `Decimal`
        // per literal in multi-row INSERTs while producing exactly the
        // same bits as the numeric-to-float conversion. Rejecting here
        // (rather than in the resolver) keeps malformed literals on the
        // AST path, which owns their error messages.
        if !is_float {
            if let Ok(n) = raw.parse::<i64>() {
                return Some(FastValue::Long(n));
            }
        }
        if !Self::numeric_literal_is_valid(&raw) {
            return None;
        }
        Some(FastValue::Number(raw))
    }

    /// Skip a balanced `(...)` (no strings expected inside type params).
    fn skip_parens(&mut self) -> bool {
        if self.peek() != Some(b'(') {
            return true;
        }
        let mut depth = 0usize;
        while let Some(c) = self.peek() {
            self.pos += 1;
            match c {
                b'(' => depth += 1,
                b')' => {
                    depth -= 1;
                    if depth == 0 {
                        return true;
                    }
                }
                _ => {}
            }
        }
        false
    }

    fn cast_kind(words: &[String]) -> Option<FastCast> {
        let joined = words.join(" ");
        let w = joined.trim();
        Some(match w {
            "bool" | "boolean" => FastCast::Bool,
            "int2" | "smallint" | "int" | "int4" | "integer" | "bigint" | "int8" => FastCast::Long,
            "float4" | "real" | "float" | "float8" | "double" | "double precision" => {
                FastCast::Float
            }
            "numeric" | "decimal" => FastCast::Numeric,
            "text" | "varchar" | "char" | "character" | "character varying" | "name" | "citext" => {
                FastCast::Text
            }
            "timestamp" | "timestamp without time zone" => FastCast::Timestamp,
            "timestamptz" | "timestamp with time zone" => FastCast::TimestampTz,
            "date" => FastCast::Date,
            "time" | "time without time zone" => FastCast::Time,
            _ => return None,
        })
    }

    /// Trailing `::type` casts. Returns None when a cast type is not
    /// one we model (caller falls back to the AST path).
    fn casts(&mut self, mut value: FastValue) -> Option<FastValue> {
        // Bound `::type::type...` chains (review2, Finding 2): each
        // cast wraps the previous value in a `Box`, and both
        // `eval_fast_value` and the derived drop recurse over that
        // chain, so an unbounded chain in a VALUES literal aborts
        // the process. Over the bound we fall back to the AST path,
        // whose token-level shape check rejects it cleanly.
        let mut cast_depth = 0usize;
        loop {
            cast_depth += 1;
            if cast_depth > super::super::pg_compat::MAX_EXPR_RAW_DEPTH {
                return None;
            }
            self.skip_ws();
            if !(self.peek() == Some(b':') && self.peek_at(1) == Some(b':')) {
                return Some(value);
            }
            self.pos += 2;
            let mut words: Vec<String> = Vec::new();
            let mut first = true;
            loop {
                let w = self.word()?;
                let mut lw = w.to_ascii_lowercase();
                // dotted qualifier: keep only the last component
                while self.peek() == Some(b'.') {
                    self.pos += 1;
                    lw = self.word()?.to_ascii_lowercase();
                }
                if !first
                    && !matches!(
                        lw.as_str(),
                        "precision" | "without" | "with" | "time" | "zone" | "varying"
                    )
                {
                    return None;
                }
                first = false;
                words.push(lw);
                self.skip_ws();
                if self.peek() == Some(b'(') {
                    if !self.skip_parens() {
                        return None;
                    }
                    self.skip_ws();
                }
                if self.peek() == Some(b'[') {
                    return None; // array cast: AST path
                }
                // Continue only for filler words; otherwise rewind.
                let save = self.pos;
                match self.word() {
                    Some(next)
                        if matches!(
                            next.to_ascii_lowercase().as_str(),
                            "precision" | "without" | "with" | "time" | "zone" | "varying"
                        ) =>
                    {
                        // Rewind to just after the filler word start:
                        // simplest is to restore and let the loop top
                        // consume it via word() again.
                        self.pos = save;
                    }
                    _ => {
                        self.pos = save;
                        break;
                    }
                }
            }
            let kind = Self::cast_kind(&words)?;
            value = FastValue::Cast(Box::new(value), kind);
        }
    }

    pub(super) fn value(&mut self) -> Option<FastValue> {
        self.skip_ws();
        let core: FastValue = match self.peek()? {
            b'\'' => FastValue::Text(self.plain_string()?),
            b'$' => {
                // $n placeholder (not dollar-quoting)
                let save = self.pos;
                self.pos += 1;
                let start = self.pos;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
                if start == self.pos {
                    self.pos = save;
                    return None;
                }
                let n: usize = std::str::from_utf8(&self.b[start..self.pos])
                    .ok()?
                    .parse()
                    .ok()?;
                if n == 0 {
                    self.pos = save;
                    return None;
                }
                self.saw_dollar = true;
                self.max_dollar = self.max_dollar.max(n);
                FastValue::Param(n - 1)
            }
            b'?' => {
                self.pos += 1;
                self.saw_q = true;
                let idx = self.seq_param;
                self.seq_param += 1;
                FastValue::Param(idx)
            }
            b'E' | b'e' if self.peek_at(1) == Some(b'\'') => {
                self.pos += 1;
                FastValue::Text(self.escape_string()?)
            }
            b'+' | b'-' => {
                // signed number, or (fallback) signed param/expression
                let save = self.pos;
                match self.number() {
                    Some(v) => v,
                    None => {
                        self.pos = save;
                        return None;
                    }
                }
            }
            c if c.is_ascii_digit()
                || (c == b'.' && matches!(self.peek_at(1), Some(b'0'..=b'9'))) =>
            {
                self.number()?
            }
            c if c.is_ascii_alphabetic() || c == b'_' => {
                let save = self.pos;
                let w = self.word()?;
                let lw = w.to_ascii_lowercase();
                match lw.as_str() {
                    "null" => FastValue::Null,
                    "default" => FastValue::Default,
                    // Only TRUE/FALSE are bare-word boolean literals,
                    // matching the AST parser (and PostgreSQL, where
                    // yes/on/y/t/... are column references). The
                    // wider set remains valid as *text* boolean input
                    // ('yes'::bool, 'yes' into a BOOLEAN column) via
                    // `parse_bool_text`. Anything else falls through
                    // to the typed-string check below and ultimately
                    // to the AST path (returning None here).
                    "true" => FastValue::Bool(true),
                    "false" => FastValue::Bool(false),
                    _ => {
                        // Typed string literal: TYPE '...' (optional
                        // type params), represented as a cast of the
                        // string so downstream typing matches.
                        let after_word = self.pos;
                        self.skip_ws();
                        if self.peek() == Some(b'(') {
                            if !self.skip_parens() {
                                return None;
                            }
                            self.skip_ws();
                        }
                        if self.peek() == Some(b'\'') {
                            let s = self.plain_string()?;
                            let kind = Self::cast_kind(std::slice::from_ref(&lw))?;
                            return self.casts(FastValue::Cast(Box::new(FastValue::Text(s)), kind));
                        }
                        self.pos = after_word;
                        self.pos = save;
                        return None;
                    }
                }
            }
            _ => return None,
        };
        self.casts(core)
    }
}

// ---------------------------------------------------------------------------
// SELECT streaming scan (bounded memory, both protocols)
// ---------------------------------------------------------------------------

/// Bounded-memory, partition-by-partition scanner for the simple
/// single-table SELECT shape (projection + WHERE + LIMIT/OFFSET) used by
/// the pgwire SELECT path.
///
/// This is the same consistent-snapshot design as [`CopyOutScanner`]:
/// the constructor acquires one snapshot of every scanned partition
/// under a single publish-read hold and maps every referenced column
/// up front, so a concurrent SEAL/ALTER/DROP cannot invalidate the scan
/// and a slow consumer never holds a publish lock. `next_chunk` runs
/// the ordinary projection/filter kernels over one bounded row range
/// and applies the statement's global OFFSET/LIMIT across chunks,
/// returning an owned `ResultSet` for just that range.
/// Bounded portion of one partition's index-pruned selection. Ranges
/// come from ts/parted pruning; positions come from a grouped-symbol
/// gather. Each becomes exactly one `run_select` task.
#[derive(Clone)]
pub(super) enum StreamUnit {
    Range(std::ops::Range<usize>),
    Positions(Vec<u32>),
}
