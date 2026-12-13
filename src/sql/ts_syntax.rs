//! Pre-parser for QuestDB-style time-series SQL extensions that
//! `sqlparser` cannot parse:
//!
//! * `SAMPLE BY <interval> [FILL(...)] [ALIGN TO CALENDAR|FIRST OBSERVATION]`
//! * `LATEST ON <ts> [PARTITION BY <col>[, ...]]`
//! * `ASOF JOIN` / `LT JOIN ... [ON (...)] [TOLERANCE <interval>]`
//!
//! The SQL text is lexed respectfully — string literals (`''` escapes),
//! quoted identifiers (`""` escapes), `--` line comments and `/* */`
//! block comments are never mistaken for keywords, and parentheses
//! depth plus `SELECT` scopes are tracked so clauses are found per
//! SELECT scope (including inside subqueries, CTE bodies and derived
//! tables). Extracted clauses are removed from the text handed to
//! `sqlparser` (ASOF/LT joins are rewritten to the Snowflake-style
//! `ASOF JOIN ... MATCH_CONDITION (...)` form sqlparser understands)
//! and carried to the planner in a [`TsCursor`], keyed by SELECT
//! scope (scope ids assigned in textual `SELECT`-token order; the
//! planner maps AST `Select` nodes to the same ids by preorder
//! traversal), so clause consumption does not depend on the order in
//! which the planner happens to visit subqueries. Unknown or
//! misplaced uses yield a clear
//! [`crate::Error::Unsupported`]/parse error — never a panic (the lexer
//! is total over arbitrary byte strings, including truncations).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::error::{Error, Result};

use super::value::Value;

// ---------------------------------------------------------------------------
// Extracted clause data
// ---------------------------------------------------------------------------

/// `FILL(...)` mode of a `SAMPLE BY` clause.
#[derive(Debug, Clone, PartialEq)]
pub enum FillSpec {
    /// Empty buckets omitted (the default).
    None,
    /// Empty buckets emitted with NULL aggregates (counts are 0).
    Null,
    /// Empty buckets carry the previous bucket's aggregate values.
    Prev,
    /// Empty buckets linearly interpolate numeric aggregate values.
    Linear,
    /// Empty buckets carry this constant for non-count aggregates
    /// (counts are 0).
    Const(Value),
}

/// One extracted `SAMPLE BY` clause.
#[derive(Debug, Clone, PartialEq)]
pub struct SampleSpec {
    /// Bucket width in nanoseconds.
    pub interval_ns: i64,
    /// Fill mode.
    pub fill: FillSpec,
    /// `true` for `ALIGN TO FIRST OBSERVATION`,
    /// `false` (default) for `ALIGN TO CALENDAR`.
    pub align_first: bool,
}

/// One extracted `LATEST ON ... [PARTITION BY ...]` clause.
#[derive(Debug, Clone, PartialEq)]
pub struct LatestSpec {
    /// Timestamp column name (normalized like an unquoted identifier;
    /// quoted spellings preserved).
    pub ts_col: String,
    /// Partition (key) column names, possibly empty.
    pub partition_cols: Vec<String>,
}

/// One extracted `ASOF JOIN` / `LT JOIN` occurrence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AsofSpec {
    /// Tolerance in nanoseconds, when a `TOLERANCE` clause was given.
    pub tolerance_ns: Option<i64>,
    /// `true` for `LT JOIN` (strictly earlier match; `q.ts < t.ts`),
    /// `false` for `ASOF JOIN` (`q.ts <= t.ts`).
    pub strict: bool,
}

/// One extracted `SEAL TABLE <t> [FOR DATE '<date>']` clause
/// (Phase 7a): seal partition(s) clustered by the table's
/// `CLUSTER BY` column.
#[derive(Debug, Clone, PartialEq)]
pub struct SealSpec {
    pub table: String,
    pub date: Option<crate::types::Date>,
}

/// All clauses extracted from one statement, keyed by SELECT scope
/// id (assigned in textual `SELECT`-token order, starting at 0).
/// ASOF specs are keyed by `(scope id, join ordinal within that
/// scope's FROM clause, textual order)`.
#[derive(Debug, Default, Clone)]
pub struct TsExtras {
    pub samples: HashMap<usize, SampleSpec>,
    pub latests: HashMap<usize, LatestSpec>,
    pub asofs: HashMap<(usize, usize), AsofSpec>,
    /// `CLUSTER BY (<col>)` from a `CREATE TABLE` (Phase 7a).
    pub cluster_by: Option<String>,
    /// `SEAL TABLE …` statement (Phase 7a); the statement text is
    /// replaced by a dummy `SELECT 1` for the sqlparser pass.
    pub seal: Option<SealSpec>,
}

/// Result of [`preparse`]: rewritten SQL plus extracted clauses.
pub struct Preparsed {
    pub sql: String,
    pub extras: TsExtras,
}

/// Cursor over extracted clauses shared with the planner (via
/// `PlanCtx`). Clauses are consumed by SELECT scope: the planner maps
/// each AST `Select` node to its pre-parser scope id (preorder
/// traversal assigns the same ids) and enters that scope while
/// planning it. Anything left over after planning means a clause
/// appeared where the planner never looks (misplaced) and is reported
/// as an error by [`Self::finish`].
pub struct TsCursor {
    samples: HashMap<usize, SampleSpec>,
    latests: HashMap<usize, LatestSpec>,
    asofs: HashMap<(usize, usize), AsofSpec>,
    cluster_by: Option<String>,
    scope_map: HashMap<usize, usize>,
    current_scope: Option<usize>,
    asof_next: HashMap<usize, usize>,
}

impl TsCursor {
    pub fn new(extras: TsExtras) -> Self {
        TsCursor {
            samples: extras.samples,
            latests: extras.latests,
            asofs: extras.asofs,
            cluster_by: extras.cluster_by,
            scope_map: HashMap::new(),
            current_scope: None,
            asof_next: HashMap::new(),
        }
    }

    pub fn empty() -> Self {
        Self::new(TsExtras::default())
    }

    /// Install the AST-pointer -> scope-id map (built by the planner
    /// via preorder traversal of the parsed statement).
    pub fn set_scope_map(&mut self, map: HashMap<usize, usize>) {
        self.scope_map = map;
    }

    /// Scope id for an AST `Select` node address, if mapped.
    pub fn scope_for_select(&self, ptr: usize) -> Option<usize> {
        self.scope_map.get(&ptr).copied()
    }

    /// Enter `scope`, returning the previous current scope.
    pub fn enter_scope(&mut self, scope: Option<usize>) -> Option<usize> {
        std::mem::replace(&mut self.current_scope, scope)
    }

    /// Restore the scope saved by [`Self::enter_scope`].
    pub fn exit_scope(&mut self, prev: Option<usize>) {
        self.current_scope = prev;
    }

    pub fn pop_sample(&mut self) -> Option<SampleSpec> {
        let scope = self.current_scope?;
        self.samples.remove(&scope)
    }

    pub fn pop_latest(&mut self) -> Option<LatestSpec> {
        let scope = self.current_scope?;
        self.latests.remove(&scope)
    }

    /// Take the `CLUSTER BY (<col>)` clause, if any (consumed by
    /// `CREATE TABLE` planning).
    pub fn pop_cluster_by(&mut self) -> Option<String> {
        self.cluster_by.take()
    }

    pub fn pop_asof(&mut self) -> Option<AsofSpec> {
        let scope = self.current_scope?;
        let ord_entry = self.asof_next.entry(scope).or_insert(0);
        let ord = *ord_entry;
        *ord_entry = ord + 1;
        self.asofs.remove(&(scope, ord))
    }

    /// Error if any extracted clause was never consumed by the planner.
    pub fn finish(&self) -> Result<()> {
        if let Some(s) = self.samples.values().next() {
            return Err(Error::Unsupported(format!(
                "misplaced SAMPLE BY clause (interval {} ns) with no enclosing SELECT to apply it to",
                s.interval_ns
            )));
        }
        if let Some(l) = self.latests.values().next() {
            return Err(Error::Unsupported(format!(
                "misplaced LATEST ON clause (timestamp column {:?}) with no enclosing SELECT to apply it to",
                l.ts_col
            )));
        }
        if !self.asofs.is_empty() {
            return Err(Error::Unsupported(
                "misplaced ASOF JOIN clause with no enclosing FROM to apply it to".to_string(),
            ));
        }
        if let Some(col) = &self.cluster_by {
            return Err(Error::Unsupported(format!(
                "misplaced CLUSTER BY ({col}) clause with no CREATE TABLE to apply it to"
            )));
        }
        Ok(())
    }
}

/// Shared cursor handle threaded through `PlanCtx`.
pub type SharedTsCursor = Arc<Mutex<TsCursor>>;

pub fn lock_cursor(cursor: &SharedTsCursor) -> std::sync::MutexGuard<'_, TsCursor> {
    match cursor.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

// ---------------------------------------------------------------------------
// Lexer (total: never panics, never fails)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokKind {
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
struct Tok {
    kind: TokKind,
    start: usize,
    end: usize,
}

fn is_word_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

fn is_word_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

fn lex(input: &str) -> Vec<Tok> {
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

fn tok_text<'a>(input: &'a str, tok: &Tok) -> &'a str {
    input.get(tok.start..tok.end).unwrap_or("")
}

fn is_word(input: &str, tok: Option<&Tok>, kw: &str) -> bool {
    match tok {
        Some(t) if t.kind == TokKind::Word => tok_text(input, t).eq_ignore_ascii_case(kw),
        _ => false,
    }
}

fn is_sym(tok: Option<&Tok>, c: u8) -> bool {
    matches!(tok, Some(t) if t.kind == TokKind::Sym(c))
}

/// Unquoted identifier text (lowercased) or quoted identifier inner
/// text (with doubled quotes unescaped), for clause column names.
fn ident_name(input: &str, tok: &Tok) -> Option<String> {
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

/// Nanoseconds for a unit suffix, if supported.
fn unit_ns(unit: &str) -> Option<i64> {
    let u = unit.to_ascii_lowercase();
    Some(match u.as_str() {
        "us" => 1_000i64,
        "ms" => 1_000_000i64,
        "s" => 1_000_000_000i64,
        "m" => 60 * 1_000_000_000i64,
        "h" => 3_600 * 1_000_000_000i64,
        "d" => 86_400 * 1_000_000_000i64,
        "w" => 604_800 * 1_000_000_000i64,
        _ => return None,
    })
}

/// Parse one interval token's text (`<digits><unit>`).
fn parse_interval_token(text: &str) -> std::result::Result<i64, String> {
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (digits, unit) = text.split_at(split);
    if digits.is_empty() || unit.is_empty() {
        return Err(format!("invalid interval {text:?} (expected <n><unit>)"));
    }
    let n: i64 = digits
        .parse()
        .map_err(|_| format!("invalid interval {text:?} (expected <n><unit>)"))?;
    let mult = unit_ns(unit).ok_or_else(|| {
        format!("unsupported interval unit in {text:?} (supported: us, ms, s, m, h, d, w)")
    })?;
    n.checked_mul(mult)
        .ok_or_else(|| format!("interval {text:?} is too large"))
}

/// Parse an interval starting at token `i` (one or more compound parts
/// like `1m`, `500ms`, `1 m`, or `1m30s`). Returns `(ns, next_index)`.
fn parse_interval(
    input: &str,
    toks: &[Tok],
    mut i: usize,
) -> std::result::Result<(i64, usize), Error> {
    let mut total: i64 = 0;
    let mut parts = 0usize;
    loop {
        let tok = toks.get(i).copied();
        match tok {
            Some(t) if t.kind == TokKind::Interval => {
                let text = tok_text(input, &t);
                let ns = parse_interval_token(text).map_err(Error::Parse)?;
                total = total
                    .checked_add(ns)
                    .ok_or_else(|| Error::Parse("interval is too large".to_string()))?;
                parts += 1;
                i += 1;
            }
            Some(t) if t.kind == TokKind::Number => {
                // Spaced form `<n> <unit>`.
                let unit_tok = toks.get(i + 1).copied();
                let is_unit = matches!(unit_tok, Some(u) if u.kind == TokKind::Word)
                    && unit_tok.is_some_and(|u| unit_ns(tok_text(input, &u)).is_some());
                if !is_unit {
                    break;
                }
                let text = tok_text(input, &t);
                let n: i64 = text
                    .parse()
                    .map_err(|_| Error::Parse(format!("invalid interval count {text:?}")))?;
                let unit = tok_text(input, &unit_tok.expect("unit token"));
                let mult = unit_ns(unit)
                    .ok_or_else(|| Error::Parse(format!("unsupported interval unit {unit:?}")))?;
                total = total
                    .checked_add(
                        n.checked_mul(mult)
                            .ok_or_else(|| Error::Parse("interval is too large".to_string()))?,
                    )
                    .ok_or_else(|| Error::Parse("interval is too large".to_string()))?;
                parts += 1;
                i += 2;
            }
            _ => break,
        }
    }
    if parts == 0 {
        return Err(Error::Parse(
            "expected a time interval like 1m, 500ms, 10s (supported units: us, ms, s, m, h, d, w)"
                .to_string(),
        ));
    }
    Ok((total, i))
}

/// Index just past the balanced `(...)` group starting at token `i`
/// (which must be `(`), or `toks.len()` when unbalanced.
fn skip_balanced(toks: &[Tok], mut i: usize) -> usize {
    let mut depth = 0i32;
    while i < toks.len() {
        match toks[i].kind {
            TokKind::Sym(b'(') => depth += 1,
            TokKind::Sym(b')') => {
                depth -= 1;
                i += 1;
                if depth <= 0 {
                    return i;
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    i
}

/// Keywords that end a table factor / join relation.
fn is_relation_stop_word(word_upper: &str) -> bool {
    matches!(
        word_upper,
        "ON" | "MATCH_CONDITION"
            | "TOLERANCE"
            | "WHERE"
            | "GROUP"
            | "ORDER"
            | "LIMIT"
            | "HAVING"
            | "WINDOW"
            | "UNION"
            | "EXCEPT"
            | "INTERSECT"
            | "JOIN"
            | "INNER"
            | "LEFT"
            | "RIGHT"
            | "FULL"
            | "CROSS"
            | "NATURAL"
            | "ASOF"
            | "LT"
            | "SEMI"
            | "ANTI"
            | "LATERAL"
    )
}

struct Edit {
    start: usize,
    end: usize,
    replacement: String,
}

/// Find the end (token index, exclusive) of the relation factor
/// starting at token `i` (just after `JOIN`).
fn relation_end(input: &str, toks: &[Tok], i: usize) -> usize {
    let mut j = i;
    match toks.get(j) {
        Some(t) if t.kind == TokKind::Sym(b'(') => {
            j = skip_balanced(toks, j);
        }
        Some(t) if t.kind == TokKind::Word || t.kind == TokKind::QIdent => {
            j += 1;
            while is_sym(toks.get(j), b'.')
                && matches!(
                    toks.get(j + 1).map(|t| t.kind),
                    Some(TokKind::Word) | Some(TokKind::QIdent)
                )
            {
                j += 2;
            }
        }
        _ => return j,
    }
    // Optional alias: [AS] name [(cols)].
    if is_word(input, toks.get(j), "AS") {
        j += 1;
        if matches!(
            toks.get(j).map(|t| t.kind),
            Some(TokKind::Word) | Some(TokKind::QIdent)
        ) {
            j += 1;
        }
    } else if let Some(t) = toks.get(j) {
        if t.kind == TokKind::QIdent {
            j += 1;
        } else if t.kind == TokKind::Word {
            let upper = tok_text(input, t).to_ascii_uppercase();
            if !is_relation_stop_word(&upper) {
                j += 1;
            }
        }
    }
    if is_sym(toks.get(j), b'(')
        && !matches!(toks.get(j - 1).map(|t| t.kind), Some(TokKind::Word) if is_relation_stop_word(&tok_text(input, &toks[j-1]).to_ascii_uppercase()))
    {
        // Column-alias list `alias(a, b)` — only when directly after an
        // alias we just consumed (a following `(` here after a bare
        // table name would be a table function; sqlparser will reject
        // that shape anyway, and consuming it is harmless).
        j = skip_balanced(toks, j);
    }
    j
}

struct AsofScan {
    /// Byte position to insert MATCH_CONDITION at.
    insert_at: usize,
    /// Condition text (inside of ON parens, or the raw ON expression).
    cond: String,
    /// Span of the ON clause to delete (tokens ON..end), if any.
    on_span: Option<(usize, usize)>,
    /// Span of the TOLERANCE clause to delete (tokens), if any.
    tol_span: Option<(usize, usize)>,
    tolerance_ns: Option<i64>,
    native: bool,
}

/// Analyze the tokens after an `ASOF JOIN`/`LT JOIN` (starting just
/// after the JOIN keyword) without consuming them.
fn scan_asof(
    input: &str,
    toks: &[Tok],
    join_kw_idx: usize,
) -> std::result::Result<AsofScan, Error> {
    let rel_end = relation_end(input, toks, join_kw_idx + 1);
    let insert_at = toks
        .get(rel_end.saturating_sub(1))
        .map(|t| t.end)
        .unwrap_or_else(|| input.len());
    let mut j = rel_end;
    let mut depth = 0i32;
    let mut on_span: Option<(usize, usize)> = None;
    let mut tol_span: Option<(usize, usize)> = None;
    let mut cond: Option<String> = None;
    let mut tolerance_ns: Option<i64> = None;
    let mut native = false;
    while j < toks.len() {
        let t = toks[j];
        match t.kind {
            TokKind::Sym(b'(') => depth += 1,
            TokKind::Sym(b')') => {
                if depth == 0 {
                    break;
                }
                depth -= 1;
            }
            TokKind::Sym(b';') => {
                if depth == 0 {
                    break;
                }
            }
            TokKind::Sym(b',') => {
                if depth == 0 {
                    break;
                }
            }
            TokKind::Word if depth == 0 => {
                let upper = tok_text(input, &t).to_ascii_uppercase();
                match upper.as_str() {
                    "MATCH_CONDITION" => {
                        native = true;
                        break;
                    }
                    "ON" => {
                        if on_span.is_none() {
                            let on_start = j;
                            j += 1;
                            if is_sym(toks.get(j), b'(') {
                                let group_end = skip_balanced(toks, j);
                                let open = toks[j];
                                let close_idx = group_end.saturating_sub(1);
                                let close_start =
                                    toks.get(close_idx).map(|x| x.start).unwrap_or(input.len());
                                let inner = input
                                    .get(open.end..close_start)
                                    .unwrap_or("")
                                    .trim()
                                    .to_string();
                                cond = Some(if inner.is_empty() {
                                    "TRUE".to_string()
                                } else {
                                    inner
                                });
                                on_span = Some((on_start, group_end));
                                j = group_end;
                                continue;
                            } else {
                                // Bare ON expression until a boundary.
                                let expr_start =
                                    toks.get(j).map(|x| x.start).unwrap_or(input.len());
                                let mut d = 0i32;
                                let mut k = j;
                                while k < toks.len() {
                                    let tk = toks[k];
                                    if tk.kind == TokKind::Sym(b'(') {
                                        d += 1;
                                    } else if tk.kind == TokKind::Sym(b')') {
                                        if d == 0 {
                                            break;
                                        }
                                        d -= 1;
                                    } else if d == 0 {
                                        match tk.kind {
                                            TokKind::Sym(b';') | TokKind::Sym(b',') => break,
                                            TokKind::Word => {
                                                let w = tok_text(input, &tk).to_ascii_uppercase();
                                                if matches!(
                                                    w.as_str(),
                                                    "TOLERANCE"
                                                        | "WHERE"
                                                        | "GROUP"
                                                        | "ORDER"
                                                        | "LIMIT"
                                                        | "HAVING"
                                                        | "WINDOW"
                                                        | "UNION"
                                                        | "EXCEPT"
                                                        | "INTERSECT"
                                                        | "JOIN"
                                                        | "INNER"
                                                        | "LEFT"
                                                        | "RIGHT"
                                                        | "FULL"
                                                        | "CROSS"
                                                ) {
                                                    break;
                                                }
                                            }
                                            _ => {}
                                        }
                                    }
                                    k += 1;
                                }
                                let expr_end = toks
                                    .get(k.saturating_sub(1))
                                    .map(|x| x.end)
                                    .unwrap_or(input.len());
                                let text = input
                                    .get(expr_start..expr_end)
                                    .unwrap_or("")
                                    .trim()
                                    .to_string();
                                cond = Some(if text.is_empty() {
                                    "TRUE".to_string()
                                } else {
                                    text
                                });
                                on_span = Some((on_start, k));
                                j = k;
                                continue;
                            }
                        }
                    }
                    "TOLERANCE" => {
                        let tol_start = j;
                        let (ns, next) = parse_interval(input, toks, j + 1)?;
                        tolerance_ns = Some(ns);
                        tol_span = Some((tol_start, next));
                        j = next;
                        continue;
                    }
                    "WHERE" | "GROUP" | "ORDER" | "LIMIT" | "HAVING" | "WINDOW" | "UNION"
                    | "EXCEPT" | "INTERSECT" | "JOIN" | "INNER" | "LEFT" | "RIGHT" | "FULL"
                    | "CROSS" => break,
                    _ => {}
                }
            }
            _ => {}
        }
        j += 1;
    }
    Ok(AsofScan {
        insert_at,
        cond: cond.unwrap_or_else(|| "TRUE".to_string()),
        on_span,
        tol_span,
        tolerance_ns,
        native,
    })
}

fn unquote_string_token(text: &str) -> String {
    let inner = text
        .strip_prefix('\'')
        .and_then(|s| s.strip_suffix('\''))
        .unwrap_or(text);
    inner.replace("''", "'")
}

fn parse_number_literal(text: &str) -> std::result::Result<Value, Error> {
    if text.contains('.') || text.contains('e') || text.contains('E') {
        text.parse::<f64>()
            .map(Value::Float)
            .map_err(|_| Error::Parse(format!("invalid numeric literal {text:?}")))
    } else {
        match text.parse::<i64>() {
            Ok(v) => Ok(Value::Long(v)),
            Err(_) => text
                .parse::<f64>()
                .map(Value::Float)
                .map_err(|_| Error::Parse(format!("invalid numeric literal {text:?}"))),
        }
    }
}

/// Parse the inside of `FILL(...)` (token range) into a [`FillSpec`].
fn parse_fill(
    input: &str,
    toks: &[Tok],
    from: usize,
    to: usize,
) -> std::result::Result<FillSpec, Error> {
    let inner: Vec<&Tok> = toks
        .get(from..to)
        .map(|s| s.iter().collect())
        .unwrap_or_default();
    let err = || {
        Error::Unsupported(
            "FILL argument must be one of NONE, NULL, PREV, LINEAR, or a single constant literal"
                .to_string(),
        )
    };
    if inner.is_empty() {
        return Err(err());
    }
    if inner.len() == 1 {
        let t = inner[0];
        return Ok(match t.kind {
            TokKind::Word => {
                let w = tok_text(input, t).to_ascii_uppercase();
                match w.as_str() {
                    "NONE" => FillSpec::None,
                    "NULL" => FillSpec::Null,
                    "PREV" => FillSpec::Prev,
                    "LINEAR" => FillSpec::Linear,
                    "TRUE" => FillSpec::Const(Value::Bool(true)),
                    "FALSE" => FillSpec::Const(Value::Bool(false)),
                    _ => return Err(err()),
                }
            }
            TokKind::Number => FillSpec::Const(parse_number_literal(tok_text(input, t))?),
            TokKind::Str => FillSpec::Const(Value::Text(unquote_string_token(tok_text(input, t)))),
            _ => return Err(err()),
        });
    }
    if inner.len() == 2 {
        let (a, b) = (inner[0], inner[1]);
        if a.kind == TokKind::Sym(b'-') && b.kind == TokKind::Number {
            let text = tok_text(input, b);
            return match parse_number_literal(text)? {
                Value::Long(v) => Ok(FillSpec::Const(Value::Long(-v))),
                Value::Float(f) => Ok(FillSpec::Const(Value::Float(-f))),
                _ => Err(err()),
            };
        }
    }
    Err(err())
}

/// Pre-parse one SQL statement, extracting time-series clauses.
/// Returns the rewritten SQL (clauses removed / ASOF joins rewritten
/// to sqlparser's MATCH_CONDITION form) plus the extracted clauses.
pub fn preparse(sql: &str) -> Result<Preparsed> {
    let toks = lex(sql);
    let mut extras = TsExtras::default();
    let mut edits: Vec<Edit> = Vec::new();
    let mut depth: i32 = 0;
    // (scope id, paren depth at the SELECT token); ids assigned in
    // textual SELECT-token order.
    let mut scopes: Vec<(usize, i32)> = Vec::new();
    let mut next_scope: usize = 0;
    let mut asof_ordinals: HashMap<usize, usize> = HashMap::new();
    let mut i = 0usize;
    while i < toks.len() {
        let tok = toks[i];
        match tok.kind {
            TokKind::Sym(b'(') => {
                depth += 1;
                i += 1;
                continue;
            }
            TokKind::Sym(b')') => {
                depth = (depth - 1).max(0);
                while scopes.last().is_some_and(|&(_, d)| d > depth) {
                    scopes.pop();
                }
                i += 1;
                continue;
            }
            TokKind::Sym(b';') => {
                scopes.clear();
                i += 1;
                continue;
            }
            TokKind::Word => {
                let upper = tok_text(sql, &tok).to_ascii_uppercase();
                if upper == "SELECT" {
                    scopes.push((next_scope, depth));
                    next_scope += 1;
                    i += 1;
                    continue;
                }
                // Scope id of the innermost SELECT at this depth.
                let cur_scope: Option<usize> = scopes
                    .last()
                    .filter(|(_, d)| *d == depth)
                    .map(|(id, _)| *id);
                // ---- CLUSTER BY (<col>) in CREATE TABLE (Phase 7a) ----
                if upper == "CLUSTER" && is_word(sql, toks.get(i + 1), "BY") && depth == 0 {
                    // Expect: CLUSTER BY ( <ident> )
                    let open = i + 2;
                    if !is_sym(toks.get(open), b'(') {
                        return Err(Error::Parse(
                            "CLUSTER BY must be followed by (<column>)".to_string(),
                        ));
                    }
                    let col_tok = toks.get(open + 1).copied().ok_or_else(|| {
                        Error::Parse("unterminated CLUSTER BY clause".to_string())
                    })?;
                    let col = ident_name(sql, &col_tok).ok_or_else(|| {
                        Error::Parse("CLUSTER BY expects a single column name".to_string())
                    })?;
                    let after = open + 2;
                    if is_sym(toks.get(after), b',') {
                        return Err(Error::Unsupported(
                            "CLUSTER BY supports a single symbol column".to_string(),
                        ));
                    }
                    if !is_sym(toks.get(after), b')') {
                        return Err(Error::Parse("CLUSTER BY expects (<column>)".to_string()));
                    }
                    if extras.cluster_by.replace(col).is_some() {
                        return Err(Error::Unsupported(
                            "multiple CLUSTER BY clauses in one CREATE TABLE".to_string(),
                        ));
                    }
                    edits.push(Edit {
                        start: tok.start,
                        end: toks[after].end,
                        replacement: " ".to_string(),
                    });
                    i = after + 1;
                    continue;
                }
                // ---- SEAL TABLE <t> [FOR DATE '<date>'] (Phase 7a) ----
                if upper == "SEAL"
                    && depth == 0
                    && is_word(sql, toks.get(i + 1), "TABLE")
                    && extras.seal.is_none()
                {
                    let mut j = i + 2;
                    // Table name: ident [. ident]* — take the last part.
                    let take_name = |j: usize| -> Result<(String, usize)> {
                        let name_tok = toks.get(j).copied().ok_or_else(|| {
                            Error::Parse("SEAL TABLE expects a table name".to_string())
                        })?;
                        let part = ident_name(sql, &name_tok).ok_or_else(|| {
                            Error::Parse("SEAL TABLE expects a table name".to_string())
                        })?;
                        Ok((part, j + 1))
                    };
                    let (mut table, next) = take_name(j)?;
                    j = next;
                    while is_sym(toks.get(j), b'.') {
                        let (part, next) = take_name(j + 1)?;
                        table = part;
                        j = next;
                    }
                    let mut date = None;
                    if is_word(sql, toks.get(j), "FOR") {
                        if !is_word(sql, toks.get(j + 1), "DATE") {
                            return Err(Error::Parse(
                                "SEAL TABLE ... FOR must be followed by DATE".to_string(),
                            ));
                        }
                        let date_tok = toks.get(j + 2).copied().ok_or_else(|| {
                            Error::Parse("FOR DATE expects a date string literal".to_string())
                        })?;
                        if date_tok.kind != TokKind::Str {
                            return Err(Error::Parse(
                                "FOR DATE expects a date string literal like '2026-01-01'"
                                    .to_string(),
                            ));
                        }
                        let raw = unquote_string_token(tok_text(sql, &date_tok));
                        let dotted = raw.replace('-', ".");
                        let parsed = crate::types::Date::parse(&dotted).map_err(|_| {
                            Error::Parse(format!(
                                "invalid FOR DATE {raw:?} (expected 'YYYY-MM-DD')"
                            ))
                        })?;
                        date = Some(parsed);
                        j += 3;
                    }
                    let end = toks
                        .get(j.saturating_sub(1))
                        .map(|t| t.end)
                        .unwrap_or(sql.len());
                    extras.seal = Some(SealSpec { table, date });
                    edits.push(Edit {
                        start: tok.start,
                        end,
                        replacement: "SELECT 1".to_string(),
                    });
                    i = j;
                    continue;
                }
                // ---- SAMPLE BY ----
                if upper == "SAMPLE" && is_word(sql, toks.get(i + 1), "BY") {
                    let Some(scope_id) = cur_scope else {
                        return Err(Error::Unsupported(
                            "SAMPLE BY is only allowed directly inside a SELECT".to_string(),
                        ));
                    };
                    let (interval_ns, mut j) = parse_interval(sql, &toks, i + 2)?;
                    if interval_ns <= 0 {
                        return Err(Error::Parse(
                            "SAMPLE BY interval must be positive".to_string(),
                        ));
                    }
                    let mut fill = FillSpec::None;
                    let mut align_first = false;
                    // Optional FILL(...) / ALIGN TO ... in any order.
                    loop {
                        if is_word(sql, toks.get(j), "FILL") && is_sym(toks.get(j + 1), b'(') {
                            let group_end = skip_balanced(&toks, j + 1);
                            let inner_from = j + 2;
                            let inner_to = group_end.saturating_sub(1);
                            if inner_from > inner_to || group_end > toks.len() {
                                return Err(Error::Parse(
                                    "unterminated FILL(...) clause".to_string(),
                                ));
                            }
                            fill = parse_fill(sql, &toks, inner_from, inner_to)?;
                            j = group_end;
                            continue;
                        }
                        if is_word(sql, toks.get(j), "ALIGN") && is_word(sql, toks.get(j + 1), "TO")
                        {
                            if is_word(sql, toks.get(j + 2), "CALENDAR") {
                                align_first = false;
                                j += 3;
                                continue;
                            }
                            if is_word(sql, toks.get(j + 2), "FIRST")
                                && is_word(sql, toks.get(j + 3), "OBSERVATION")
                            {
                                align_first = true;
                                j += 4;
                                continue;
                            }
                            return Err(Error::Unsupported(
                                "ALIGN TO must be CALENDAR or FIRST OBSERVATION".to_string(),
                            ));
                        }
                        break;
                    }
                    let _ = &mut j;
                    if extras
                        .samples
                        .insert(
                            scope_id,
                            SampleSpec {
                                interval_ns,
                                fill,
                                align_first,
                            },
                        )
                        .is_some()
                    {
                        return Err(Error::Unsupported(
                            "multiple SAMPLE BY clauses in one SELECT".to_string(),
                        ));
                    }
                    let start = tok.start;
                    let end = toks
                        .get(j.saturating_sub(1))
                        .map(|t| t.end)
                        .unwrap_or(sql.len());
                    edits.push(Edit {
                        start,
                        end,
                        replacement: " ".to_string(),
                    });
                    i = j;
                    continue;
                }
                // ---- LATEST ON ----
                if upper == "LATEST" && is_word(sql, toks.get(i + 1), "ON") {
                    let Some(scope_id) = cur_scope else {
                        return Err(Error::Unsupported(
                            "LATEST ON is only allowed directly inside a SELECT".to_string(),
                        ));
                    };
                    let col_tok = toks.get(i + 2).copied().ok_or_else(|| {
                        Error::Parse("LATEST ON requires a timestamp column".to_string())
                    })?;
                    let ts_col = ident_name(sql, &col_tok).ok_or_else(|| {
                        Error::Parse("LATEST ON requires a timestamp column name".to_string())
                    })?;
                    let mut j = i + 3;
                    let mut partition_cols = Vec::new();
                    if is_word(sql, toks.get(j), "PARTITION") && is_word(sql, toks.get(j + 1), "BY")
                    {
                        j += 2;
                        loop {
                            let ct = toks.get(j).copied().ok_or_else(|| {
                                Error::Parse(
                                    "PARTITION BY requires at least one column".to_string(),
                                )
                            })?;
                            let name = ident_name(sql, &ct).ok_or_else(|| {
                                Error::Parse("PARTITION BY requires column names".to_string())
                            })?;
                            partition_cols.push(name);
                            j += 1;
                            if is_sym(toks.get(j), b',') {
                                j += 1;
                                continue;
                            }
                            break;
                        }
                    }
                    if extras
                        .latests
                        .insert(
                            scope_id,
                            LatestSpec {
                                ts_col,
                                partition_cols,
                            },
                        )
                        .is_some()
                    {
                        return Err(Error::Unsupported(
                            "multiple LATEST ON clauses in one SELECT".to_string(),
                        ));
                    }
                    let end = toks
                        .get(j.saturating_sub(1))
                        .map(|t| t.end)
                        .unwrap_or(sql.len());
                    edits.push(Edit {
                        start: tok.start,
                        end,
                        replacement: " ".to_string(),
                    });
                    i = j;
                    continue;
                }
                // ---- ASOF JOIN / LT JOIN ----
                let is_asof = upper == "ASOF" && is_word(sql, toks.get(i + 1), "JOIN");
                let is_lt = upper == "LT" && is_word(sql, toks.get(i + 1), "JOIN");
                if is_asof || is_lt {
                    let Some(scope_id) = cur_scope else {
                        return Err(Error::Unsupported(
                            "ASOF JOIN / LT JOIN is only allowed in a FROM clause inside a SELECT"
                                .to_string(),
                        ));
                    };
                    let scan = scan_asof(sql, &toks, i + 1)?;
                    let ord_entry = asof_ordinals.entry(scope_id).or_insert(0);
                    let ord = *ord_entry;
                    *ord_entry = ord + 1;
                    extras.asofs.insert(
                        (scope_id, ord),
                        AsofSpec {
                            tolerance_ns: scan.tolerance_ns,
                            strict: is_lt,
                        },
                    );
                    if is_lt {
                        edits.push(Edit {
                            start: tok.start,
                            end: tok.end,
                            replacement: "ASOF".to_string(),
                        });
                    }
                    if !scan.native {
                        edits.push(Edit {
                            start: scan.insert_at,
                            end: scan.insert_at,
                            replacement: format!(" MATCH_CONDITION ({})", scan.cond),
                        });
                    }
                    if let Some((on_from, on_to)) = scan.on_span {
                        let start = toks.get(on_from).map(|t| t.start).unwrap_or(sql.len());
                        let end = toks
                            .get(on_to.saturating_sub(1))
                            .map(|t| t.end)
                            .unwrap_or(sql.len());
                        edits.push(Edit {
                            start,
                            end,
                            replacement: " ".to_string(),
                        });
                    }
                    if let Some((tol_from, tol_to)) = scan.tol_span {
                        let start = toks.get(tol_from).map(|t| t.start).unwrap_or(sql.len());
                        let end = toks
                            .get(tol_to.saturating_sub(1))
                            .map(|t| t.end)
                            .unwrap_or(sql.len());
                        edits.push(Edit {
                            start,
                            end,
                            replacement: " ".to_string(),
                        });
                    }
                    i += 1;
                    continue;
                }
            }
            _ => {}
        }
        i += 1;
    }

    // Apply edits in order, skipping any that fall inside an already
    // applied span (e.g. a SAMPLE BY removal inside a deleted ON).
    edits.sort_by_key(|e| (e.start, e.end));
    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    for edit in &edits {
        if edit.start < cursor {
            continue;
        }
        if edit.start > sql.len() || edit.end > sql.len() || edit.end < edit.start {
            continue;
        }
        out.push_str(sql.get(cursor..edit.start).unwrap_or(""));
        out.push_str(&edit.replacement);
        cursor = edit.end;
    }
    out.push_str(sql.get(cursor..).unwrap_or(""));
    Ok(Preparsed { sql: out, extras })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keywords_in_strings_and_comments_ignored() {
        let sql = "SELECT 'SAMPLE BY 1m ASOF JOIN' /* LATEST ON x */ FROM t -- SAMPLE BY 1h\n";
        let p = preparse(sql).expect("preparse");
        assert!(p.extras.samples.is_empty());
        assert!(p.extras.latests.is_empty());
        assert!(p.extras.asofs.is_empty());
        assert_eq!(p.sql, sql);
    }

    #[test]
    fn quoted_identifiers_ignored() {
        let p = preparse("SELECT \"sample by\" FROM t").expect("preparse");
        assert!(p.extras.samples.is_empty());
    }

    #[test]
    fn sample_by_extracted_and_removed() {
        let p = preparse(
            "SELECT sym, avg(px) FROM trades SAMPLE BY 1m FILL(NULL) ALIGN TO FIRST OBSERVATION",
        )
        .expect("preparse");
        assert_eq!(p.extras.samples.len(), 1);
        let s = p.extras.samples.values().next().expect("one sample");
        assert_eq!(s.interval_ns, 60 * 1_000_000_000);
        assert_eq!(s.fill, FillSpec::Null);
        assert!(s.align_first);
        assert!(!p.sql.to_ascii_uppercase().contains("SAMPLE BY"));
    }

    #[test]
    fn latest_on_extracted() {
        let p = preparse("SELECT * FROM trades LATEST ON ts PARTITION BY sym, qty WHERE px > 1")
            .expect("preparse");
        assert_eq!(p.extras.latests.len(), 1);
        let l = p.extras.latests.values().next().expect("one latest");
        assert_eq!(l.ts_col, "ts");
        assert_eq!(l.partition_cols, ["sym", "qty"]);
        assert!(p.sql.contains("WHERE px > 1"));
    }

    #[test]
    fn asof_rewritten_to_match_condition() {
        let p = preparse("SELECT * FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 10s WHERE t.px > 1")
            .expect("preparse");
        assert_eq!(p.extras.asofs.len(), 1);
        let a = p.extras.asofs.values().next().expect("one asof");
        assert_eq!(a.tolerance_ns, Some(10 * 1_000_000_000));
        assert!(!a.strict);
        assert!(
            p.sql.contains("MATCH_CONDITION (t.sym = q.sym)"),
            "{}",
            p.sql
        );
        assert!(!p.sql.contains("TOLERANCE"));
    }

    #[test]
    fn lt_join_rewritten_strict() {
        let p = preparse("SELECT * FROM t LT JOIN q ON (t.sym = q.sym)").expect("preparse");
        assert!(p.extras.asofs.values().next().expect("one asof").strict);
        assert!(p.sql.contains("ASOF JOIN q MATCH_CONDITION"));
    }

    #[test]
    fn scope_keyed_asofs_inner_before_outer() {
        // The projection subquery's ASOF textually precedes the outer
        // FROM ASOF; scope keying must keep them apart: outer scope 0
        // tolerance 3s, inner scope 1 tolerance 7s.
        let p = preparse(
            "SELECT (SELECT y.px FROM trades x ASOF JOIN quotes y ON (x.sym = y.sym) TOLERANCE 7s LIMIT 1) \
             FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 3s",
        )
        .expect("preparse");
        assert_eq!(p.extras.asofs.len(), 2);
        assert_eq!(
            p.extras.asofs.get(&(0, 0)).map(|a| a.tolerance_ns),
            Some(Some(3 * 1_000_000_000))
        );
        assert_eq!(
            p.extras.asofs.get(&(1, 0)).map(|a| a.tolerance_ns),
            Some(Some(7 * 1_000_000_000))
        );
    }

    #[test]
    fn truncations_never_panic() {
        let samples = [
            "SELECT sym, avg(px) FROM trades SAMPLE BY 1m FILL(NULL) ALIGN TO FIRST OBSERVATION",
            "SELECT * FROM trades LATEST ON ts PARTITION BY sym",
            "SELECT * FROM t ASOF JOIN q ON (t.sym = q.sym AND t.qty > 1) TOLERANCE 500ms WHERE x = 'a''b'",
            "SELECT * FROM (SELECT * FROM t SAMPLE BY 1h) s ASOF JOIN q ON (s.sym = q.sym)",
        ];
        for sql in samples {
            for cut in 0..sql.len() {
                let truncated = &sql[..cut];
                let _ = preparse(truncated);
            }
            // Deleting each byte in turn must also be panic-free.
            for cut in 0..sql.len() {
                let mut mutated = sql.to_string();
                mutated.remove(cut);
                let _ = preparse(&mutated);
            }
        }
    }

    #[test]
    fn misplaced_sample_by_rejected() {
        assert!(preparse("SAMPLE BY 1m").is_err());
        assert!(preparse("SELECT * FROM t WHERE (x SAMPLE BY 1m)").is_err());
    }
}
