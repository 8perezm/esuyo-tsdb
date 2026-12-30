use super::*;

// ---------------------------------------------------------------------------
// Tokenizer for role/grant statements (handled before the planner)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Tok {
    /// Unquoted word, lowercased.
    Word(String),
    /// Quoted identifier, spelling preserved.
    Ident(String),
    /// String literal (unescaped content).
    Str(String),
    Sym(char),
}

pub(super) fn lex(sql: &str) -> Vec<Tok> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b' ' | b'\t' | b'\n' | b'\r' => i += 1,
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(bytes.len());
            }
            b'\'' => {
                i += 1;
                let mut s = String::new();
                loop {
                    if i >= bytes.len() {
                        break;
                    }
                    if bytes[i] == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            s.push('\'');
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    // consume one UTF-8 char
                    let ch_len = utf8_len(bytes[i]);
                    let end = (i + ch_len).min(bytes.len());
                    s.push_str(&sql[i..end]);
                    i = end;
                }
                out.push(Tok::Str(s));
            }
            b'"' => {
                i += 1;
                let mut s = String::new();
                loop {
                    if i >= bytes.len() {
                        break;
                    }
                    if bytes[i] == b'"' {
                        if bytes.get(i + 1) == Some(&b'"') {
                            s.push('"');
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    let ch_len = utf8_len(bytes[i]);
                    let end = (i + ch_len).min(bytes.len());
                    s.push_str(&sql[i..end]);
                    i = end;
                }
                out.push(Tok::Ident(s));
            }
            b'$' if is_dollar_quote_start(bytes, i) => {
                // $$...$$ or $tag$...$tag$
                let tag_end = sql[i..].find('$').map(|p| i + p + 1).unwrap_or(i + 1);
                let tag = &sql[i..tag_end];
                if let Some(rest) = sql[tag_end..].find(tag) {
                    out.push(Tok::Str(sql[tag_end..tag_end + rest].to_string()));
                    i = tag_end + rest + tag.len();
                } else {
                    i = bytes.len();
                }
            }
            b'(' | b')' | b',' | b'.' | b';' | b'*' | b'=' => {
                out.push(Tok::Sym(b as char));
                i += 1;
            }
            b'-' | b'+' => {
                // could start a number
                if bytes.get(i + 1).is_some_and(|c| c.is_ascii_digit()) {
                    let start = i;
                    i += 1;
                    while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                        i += 1;
                    }
                    out.push(Tok::Word(sql[start..i].to_string()));
                } else {
                    out.push(Tok::Sym(b as char));
                    i += 1;
                }
            }
            _ if b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80 => {
                let start = i;
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric()
                        || bytes[i] == b'_'
                        || bytes[i] == b'$'
                        || bytes[i] >= 0x80)
                {
                    i += 1;
                }
                out.push(Tok::Word(sql[start..i].to_ascii_lowercase()));
            }
            _ => {
                // skip other punctuation bytes one at a time
                i += 1;
            }
        }
    }
    out
}

/// Session-identity form of one statement, as decided by this
/// module's own tokenizer ([`lex`]). The gateway classifies client
/// statements with this same function (see
/// `crate::gateway::classify::session_authorization_target`), so
/// the gateway's view of "is this an identity change, and to whom"
/// can never diverge from what the engine executes: comments,
/// quoting and whitespace are tokenized identically on both sides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SsaForm {
    /// `SET SESSION AUTHORIZATION <name>` (unquoted names are
    /// already lowercased by `lex`, quoted names keep their case).
    Named(String),
    /// `SET SESSION AUTHORIZATION FLOOR <name>`: also rebase the
    /// session's login (floor) user to `<name>`. Only a session
    /// that is itself superuser may set the floor; the gateway
    /// uses this form when it applies the client identity on a
    /// backend connection logged in as the backend user, so a
    /// later client `... DEFAULT` / `RESET SESSION
    /// AUTHORIZATION` restores the client identity, never the
    /// backend login user.
    Floored(String),
    /// `SET SESSION AUTHORIZATION DEFAULT` or
    /// `RESET SESSION AUTHORIZATION`.
    DefaultRestore,
    /// `DISCARD ALL`.
    DiscardAll,
}

/// Classify one statement (already split at `;` by the caller, or a
/// single statement) as a session-identity statement using [`lex`].
/// `Ok(None)` = not an identity statement. `Err(())` = the
/// statement opens like an identity change but cannot be tokenized
/// into exactly one of the forms above; callers that must fail
/// closed (the gateway) refuse it.
pub(crate) fn session_authorization_form(sql: &str) -> std::result::Result<Option<SsaForm>, ()> {
    // Cheap prefix gate (same scan the role dispatch uses): only
    // SET/RESET/DISCARD-led statements can be identity changes, and
    // the hot path (SELECT/INSERT/...) never pays for a full lex.
    let (first, _) = first_two_words(sql);
    if !matches!(first.as_str(), "set" | "reset" | "discard") {
        return Ok(None);
    }
    let toks = lex(sql);
    // Trailing semicolons carry no meaning here.
    let mut end = toks.len();
    while end > 0 && toks[end - 1] == Tok::Sym(';') {
        end -= 1;
    }
    let toks = &toks[..end];
    let word = |i: usize| -> Option<&str> {
        match toks.get(i) {
            Some(Tok::Word(w)) => Some(w.as_str()),
            _ => None,
        }
    };
    let ident_at = |i: usize| -> Option<String> {
        match toks.get(i) {
            Some(Tok::Word(w)) => Some(w.clone()),
            Some(Tok::Ident(s)) => Some(s.clone()),
            _ => None,
        }
    };
    match first.as_str() {
        "discard" => {
            if word(1) == Some("all") {
                if toks.len() == 2 {
                    Ok(Some(SsaForm::DiscardAll))
                } else {
                    Err(())
                }
            } else {
                Ok(None)
            }
        }
        "set" => {
            // SET SESSION AUTHORIZATION ...
            if word(1) == Some("session") && word(2) == Some("authorization") {
                let mut i = 3;
                let floored = word(i) == Some("floor");
                if floored {
                    i += 1;
                }
                if toks.len() != i + 1 {
                    return Err(());
                }
                return match ident_at(i) {
                    Some(name) if name == "default" && !floored => {
                        Ok(Some(SsaForm::DefaultRestore))
                    }
                    Some(name) if name == "default" => Err(()),
                    Some(name) => Ok(Some(if floored {
                        SsaForm::Floored(name)
                    } else {
                        SsaForm::Named(name)
                    })),
                    None => Err(()),
                };
            }
            // SET LOCAL SESSION AUTHORIZATION ... opens like an
            // identity change: fail closed.
            if word(1) == Some("local")
                && word(2) == Some("session")
                && word(3) == Some("authorization")
            {
                return Err(());
            }
            // SET AUTHORIZATION <name> (no SESSION): the pg layer
            // routes it here; fail closed rather than guess.
            if word(1) == Some("authorization") {
                return Err(());
            }
            Ok(None)
        }
        "reset" => {
            // RESET SESSION AUTHORIZATION
            if word(1) == Some("session") && word(2) == Some("authorization") {
                return if toks.len() == 3 {
                    Ok(Some(SsaForm::DefaultRestore))
                } else {
                    Err(())
                };
            }
            // RESET SESSION <not AUTHORIZATION> is a plain GUC reset.
            Ok(None)
        }
        _ => Ok(None),
    }
}

/// First two `Word` tokens of `sql` (lowercased), scanning only the
/// statement prefix (whitespace/comments skipped, mirroring `lex`).
/// Empty string when the token is absent or not a word. This is the
/// R9 speed fix for the role-statement classifiers: they previously
/// ran `lex` over the ENTIRE statement text on every statement —
/// for a 1000-row `INSERT ... VALUES` that is thousands of token
/// allocations before the fast-insert path even runs (measured
/// +15-18% on multi-row INSERT). Role/grant statements themselves
/// still lex in full inside the dispatch paths.
pub(super) fn first_two_words(sql: &str) -> (String, String) {
    fn scan_word(bytes: &[u8], i: &mut usize) -> String {
        // Skip whitespace and comments (same shapes as `lex`).
        loop {
            while *i < bytes.len() && matches!(bytes[*i], b' ' | b'\t' | b'\n' | b'\r') {
                *i += 1;
            }
            if bytes.get(*i) == Some(&b'-') && bytes.get(*i + 1) == Some(&b'-') {
                while *i < bytes.len() && bytes[*i] != b'\n' {
                    *i += 1;
                }
                continue;
            }
            if bytes.get(*i) == Some(&b'/') && bytes.get(*i + 1) == Some(&b'*') {
                *i += 2;
                while *i + 1 < bytes.len() && !(bytes[*i] == b'*' && bytes[*i + 1] == b'/') {
                    *i += 1;
                }
                *i = (*i + 2).min(bytes.len());
                continue;
            }
            break;
        }
        let start = *i;
        while *i < bytes.len()
            && (bytes[*i].is_ascii_alphanumeric()
                || bytes[*i] == b'_'
                || bytes[*i] == b'$'
                || bytes[*i] >= 0x80)
        {
            *i += 1;
        }
        if *i == start {
            // Not a word start (quote, paren, operator, ...): mirror
            // `lex` reporting a non-Word token by returning empty.
            // Consume one byte so a second call still progresses.
            *i = (*i + 1).min(bytes.len());
            return String::new();
        }
        // SAFETY of slicing: word bytes are ASCII or >=0x80 (UTF-8
        // continuation); the slice is a whole &str span of `sql`.
        String::from_utf8_lossy(&bytes[start..*i]).to_ascii_lowercase()
    }
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let first = scan_word(bytes, &mut i);
    let second = if first.is_empty() {
        String::new()
    } else {
        scan_word(bytes, &mut i)
    };
    (first, second)
}

fn utf8_len(b: u8) -> usize {
    if b < 0x80 {
        1
    } else if b >> 5 == 0b110 {
        2
    } else if b >> 4 == 0b1110 {
        3
    } else {
        4
    }
}

fn is_dollar_quote_start(bytes: &[u8], i: usize) -> bool {
    // $$ or $tag$ where tag is [A-Za-z_][A-Za-z0-9_]*
    let mut j = i + 1;
    if bytes.get(j) == Some(&b'$') {
        return true;
    }
    if !(bytes
        .get(j)
        .is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_'))
    {
        return false;
    }
    while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
        j += 1;
    }
    bytes.get(j) == Some(&b'$')
}

pub(super) struct Cursor<'a> {
    pub(super) toks: &'a [Tok],
    pub(super) pos: usize,
}

impl<'a> Cursor<'a> {
    pub(super) fn new(toks: &'a [Tok]) -> Self {
        Cursor { toks, pos: 0 }
    }
    pub(super) fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.pos)
    }
    pub(super) fn peek_word(&self) -> Option<&str> {
        match self.peek() {
            Some(Tok::Word(w)) => Some(w),
            _ => None,
        }
    }
    pub(super) fn next(&mut self) -> Option<Tok> {
        let t = self.toks.get(self.pos).cloned();
        if t.is_some() {
            self.pos += 1;
        }
        t
    }
    pub(super) fn eat_word(&mut self, w: &str) -> bool {
        if self.peek_word() == Some(w) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    pub(super) fn eat_sym(&mut self, c: char) -> bool {
        if self.peek() == Some(&Tok::Sym(c)) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    pub(super) fn at_end(&mut self) -> bool {
        // skip trailing semicolons
        while self.peek() == Some(&Tok::Sym(';')) {
            self.pos += 1;
        }
        self.pos >= self.toks.len()
    }
    /// One identifier: unquoted word (already lowercased) or quoted ident.
    pub(super) fn ident(&mut self) -> Option<String> {
        match self.next()? {
            Tok::Word(w) => Some(w),
            Tok::Ident(s) => Some(s),
            _ => None,
        }
    }
    /// Object name `a.b.c` -> last component (+ qualifier ignored,
    /// single-schema engine). Also consumes a trailing `.*`.
    pub(super) fn object_name(&mut self) -> Option<String> {
        let mut name = self.ident()?;
        loop {
            if self.eat_sym('.') {
                if self.eat_sym('*') {
                    break;
                }
                name = self.ident()?;
            } else {
                break;
            }
        }
        Some(name)
    }
    pub(super) fn string(&mut self) -> Option<String> {
        match self.next()? {
            Tok::Str(s) => Some(s),
            _ => None,
        }
    }
}

/// True for `SET LOCAL ROLE ...` / `SET LOCAL SESSION ROLE ...` /
/// `SET LOCAL SESSION AUTHORIZATION ...` (the caller already knows
/// the first two words are `set local`). Only these LOCAL forms are
/// role statements; `SET LOCAL <guc>` stays with the session-param
/// handling.
pub(super) fn set_local_role_sql(sql: &str) -> bool {
    let toks = lex(sql);
    let word = |i: usize| -> Option<&str> {
        match toks.get(i) {
            Some(Tok::Word(w)) => Some(w.as_str()),
            _ => None,
        }
    };
    word(2) == Some("role")
        || (word(2) == Some("session") && matches!(word(3), Some("role") | Some("authorization")))
}

/// Shared statement classifier for role/privilege/owner statements
/// handled by [`Engine::try_role_statement`] instead of the SQL
/// parser. Also used by the pgwire extended-protocol parse/describe
/// hooks so prepared role/grant DDL works (R4-4).
pub(crate) fn is_role_statement_sql(sql: &str) -> bool {
    // R9 speed fix: prefix scan only (see try_role_statement); the
    // ALTER TABLE ... OWNER check below still lexes in full, but
    // only for ALTER TABLE statements.
    let (first_owned, second_owned) = first_two_words(sql);
    let first = first_owned.as_str();
    let second = second_owned.as_str();
    if first.is_empty() {
        return false;
    }
    if (first == "create" && (second == "role" || second == "user" || second == "sequence"))
        || (first == "alter" && (second == "role" || second == "user"))
        || (first == "drop" && (second == "role" || second == "user" || second == "sequence"))
        || first == "grant"
        || first == "revoke"
        || (first == "set" && (second == "role" || second == "session"))
        || (first == "set" && second == "local" && set_local_role_sql(sql))
        || (first == "reset" && (second == "role" || second == "session"))
        || (first == "discard")
        || (first == "alter" && second == "default")
    {
        return true;
    }
    // ALTER TABLE [IF EXISTS] <table> OWNER TO <role>
    if first == "alter" && second == "table" {
        let toks = lex(sql);
        let mut cur = Cursor::new(&toks);
        cur.eat_word("alter");
        cur.eat_word("table");
        if cur.eat_word("if") {
            let _ = cur.eat_word("exists");
        }
        if cur.object_name().is_some() && cur.eat_word("owner") {
            return true;
        }
    }
    false
}

pub(super) fn valid_role_name(name: &str) -> bool {
    !name.is_empty()
        && name != PUBLIC_GRANTEE
        && name != LEGACY_PUBLIC_GRANTEE
        && name.len() <= 63
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$' || c == '-')
        && !name.chars().next().is_some_and(|c| c.is_ascii_digit())
        && !name.contains('\t')
        && !name.contains('\n')
}

/// Best-effort referenced-table extraction from raw SQL text
/// (identifiers after FROM/JOIN keywords). Used for CREATE VIEW
/// checks and the pg streaming fast-path gate, where a full parse is
/// not available. `INTO`/`UPDATE` targets are handled by callers.
pub fn extract_from_tables(sql: &str) -> Vec<String> {
    let toks = lex(sql);
    let mut out = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        if matches!(&toks[i], Tok::Word(w) if w == "from" || w == "join") {
            // next identifier (possibly schema-qualified)
            let mut j = i + 1;
            let mut name: Option<String> = None;
            while j < toks.len() {
                match &toks[j] {
                    Tok::Word(w) => {
                        name = Some(w.clone());
                        j += 1;
                    }
                    Tok::Ident(s) => {
                        name = Some(s.clone());
                        j += 1;
                    }
                    Tok::Sym('.') => {
                        j += 1;
                        continue;
                    }
                    _ => break,
                }
                if j < toks.len() && toks[j] == Tok::Sym('.') {
                    continue;
                }
                break;
            }
            if let Some(n) = name {
                if !out.contains(&n) {
                    out.push(n);
                }
            }
        }
        i += 1;
    }
    out
}

pub(super) fn parse_timestamp_literal(s: &str) -> Result<Option<i64>> {
    let t = s.trim();
    if t.eq_ignore_ascii_case("infinity") {
        return Ok(None);
    }
    if t.eq_ignore_ascii_case("-infinity") {
        return Ok(Some(i64::MIN / 4));
    }
    crate::sql::value::parse_timestamp_ns(t)
        .map(Some)
        .map_err(|e| parse_error(format!("invalid timestamp: {e}")))
}
