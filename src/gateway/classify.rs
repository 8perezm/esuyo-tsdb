//! Statement classification for gateway routing.
//!
//! A routing unit is one statement batch (a simple `Query`, or an
//! extended-protocol sequence up to `Sync`). Classification is by first
//! keyword after stripping leading comments/whitespace, with a
//! per-statement comment hint (`/*+ leader */`, `/*+ eventual */`,
//! `/*+ seq:<n> */`) taking precedence. Anything unrecognised routes
//! to the leader — the safe default.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Consistency {
    Eventual,
    ReadYourWrites,
    Leader,
    Seq(u64),
}

impl Consistency {
    pub fn parse(s: &str) -> Option<Self> {
        let v = s.trim().trim_matches('\'').trim().to_ascii_lowercase();
        match v.as_str() {
            "eventual" => Some(Consistency::Eventual),
            "read_your_writes" | "ryw" => Some(Consistency::ReadYourWrites),
            "leader" => Some(Consistency::Leader),
            _ => {
                if let Some(n) = v.strip_prefix("seq:") {
                    n.trim().parse::<u64>().ok().map(Consistency::Seq)
                } else if let Some(n) = v.strip_prefix("seq=") {
                    n.trim().parse::<u64>().ok().map(Consistency::Seq)
                } else {
                    None
                }
            }
        }
    }

    pub fn as_str(&self) -> String {
        match self {
            Consistency::Eventual => "eventual".to_string(),
            Consistency::ReadYourWrites => "read_your_writes".to_string(),
            Consistency::Leader => "leader".to_string(),
            Consistency::Seq(n) => format!("seq:{n}"),
        }
    }

    /// The seq a read must observe to be served by a replica, given the
    /// session's last-write seq.
    pub fn required_seq(&self, session_seq: u64) -> u64 {
        match self {
            Consistency::Seq(n) => (*n).max(session_seq),
            _ => session_seq,
        }
    }
}

/// Per-statement routing hint from a `/*+ … */` comment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hint {
    Leader,
    Eventual,
    Seq(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    /// Read-eligible (any replica within lag limits, subject to the
    /// session consistency mode).
    Read,
    /// Must go to the leader.
    Write,
    /// Session-level statement (SET/SHOW/RESET/DEALLOCATE…): applied to
    /// the chosen backend and replayed onto later backend connections.
    Session,
    Begin {
        read_only: bool,
    },
    Commit,
    Rollback,
}

impl Class {
    pub fn is_read(self) -> bool {
        matches!(self, Class::Read)
    }
    /// Whether retrying this batch on another node after a backend
    /// death with nothing forwarded is safe.
    pub fn is_retryable_read(self) -> bool {
        matches!(self, Class::Read)
    }
}

/// Strip leading `--` and (nested) `/* */` comments + whitespace.
pub fn strip_leading_comments(mut sql: &str) -> &str {
    loop {
        let trimmed = sql.trim_start();
        if let Some(rest) = trimmed.strip_prefix("--") {
            sql = match rest.find('\n') {
                Some(pos) => &rest[(pos + 1).min(rest.len())..],
                None => "",
            };
        } else if trimmed.starts_with("/*") {
            let bytes = trimmed.as_bytes();
            let mut depth = 0usize;
            let mut i = 0usize;
            let mut end = trimmed.len();
            while i + 1 < bytes.len() {
                if bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                    if depth == 0 {
                        end = i;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            sql = &trimmed[end.min(trimmed.len())..];
        } else {
            return trimmed;
        }
    }
}

fn first_word(s: &str) -> (String, &str) {
    let mut end = 0usize;
    for (i, ch) in s.char_indices() {
        if ch.is_ascii_alphabetic() || ch == '_' {
            end = i + ch.len_utf8();
        } else {
            break;
        }
    }
    (s[..end].to_ascii_uppercase(), &s[end..])
}

fn next_token(s: &str) -> (String, &str) {
    let trimmed = s.trim_start();
    let mut end = 0usize;
    for (i, ch) in trimmed.char_indices() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '.' {
            end = i + ch.len_utf8();
        } else {
            break;
        }
    }
    (trimmed[..end].to_string(), &trimmed[end..])
}

/// Extract a `/*+ … */` hint anywhere in the statement (first one wins).
pub fn extract_hint(sql: &str) -> Option<Hint> {
    let lower = sql.to_ascii_lowercase();
    let start = lower.find("/*+")?;
    let rest = &sql[start + 3..];
    let end = rest.find("*/")?;
    let body = rest[..end].trim().to_ascii_lowercase();
    for word in body.split(|c: char| c.is_whitespace() || c == ',' || c == ';') {
        match word {
            "leader" => return Some(Hint::Leader),
            "eventual" => return Some(Hint::Eventual),
            _ => {
                if let Some(Consistency::Seq(n)) = Consistency::parse(word) {
                    return Some(Hint::Seq(n));
                }
            }
        }
    }
    None
}

fn contains_word(haystack_lower: &str, word: &str) -> bool {
    haystack_lower
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .any(|w| w == word)
}

/// Functions whose execution mutates durable, session or backend
/// state even when spelled inside a read-shaped statement, so a
/// replica must never serve them:
///
/// - `nextval`/`setval` allocate/set durable sequence state on the
///   leader and are WAL-logged with the statement (design
///   §10.6/§18); a replica would refuse them (`25006`) or hand out
///   a value the leader never allocated.
/// - `currval`/`lastval` read session-local allocator state held by
///   the backend that called `nextval`, so a read spread onto
///   another backend would report them undefined.
/// - `pg_notify` publishes to the serving node's own notification
///   hub: on a replica the call succeeds but leader listeners never
///   receive the notification (#680).
/// - `set_config` changes session GUC state on the serving backend;
///   the gateway replay covers only the whole-statement literal
///   form, so other spellings must run where the session continues.
/// - `pg_cancel_backend`/`pg_terminate_backend` signal a backend of
///   the serving node; the pid a client holds refers to the leader.
/// - `esuyo_promote`/`esuyo_demote`/`esuyo_compact`/`esuyo_admin`
///   are node-admin operations (already leader-bound in the SELECT
///   arm; listed here so the other read shapes agree).
///
/// Purely observational volatile functions (`random`, `now`,
/// `gen_random_uuid`, `pg_sleep`, `pg_backend_pid`, …) are not
/// listed: they change nothing outside the statement and stay
/// replica-eligible. User-defined functions are not listed either:
/// notifications raised inside a user-defined function body are a
/// stated limit of this classifier — the gateway cannot see UDF
/// bodies, so `SELECT my_udf()` stays read-classified even if the
/// body calls `pg_notify` (the same blind spot the
/// sequence-function scan always had).
const LEADER_BOUND_READ_FNS: &[&str] = &[
    "nextval",
    "setval",
    "currval",
    "lastval",
    "pg_notify",
    "set_config",
    "pg_cancel_backend",
    "pg_terminate_backend",
    "esuyo_promote",
    "esuyo_demote",
    "esuyo_compact",
    "esuyo_admin",
];

fn word_eq_ci(word: &[u8], name: &str) -> bool {
    word.len() == name.len()
        && word
            .iter()
            .zip(name.as_bytes())
            .all(|(a, b)| a.eq_ignore_ascii_case(b))
}

/// Whether `lower` (the statement, already lowercased by the
/// classifier arms) contains `word` as a whole word token.
fn lower_has_word(lower: &str, word: &str) -> bool {
    let b = lower.as_bytes();
    let mut from = 0usize;
    while let Some(pos) = lower[from..].find(word) {
        let start = from + pos;
        let end = start + word.len();
        let before_ok =
            start == 0 || !(b[start - 1].is_ascii_alphanumeric() || b[start - 1] == b'_');
        let after_ok = end >= b.len() || !(b[end].is_ascii_alphanumeric() || b[end] == b'_');
        if before_ok && after_ok {
            return true;
        }
        from = end;
    }
    false
}

/// Cheap pre-filter for [`mentions_side_effecting_read`]: a
/// handful of substring searches (memchr-backed `str::find`) on
/// the already-lowercased statement — trigger substrings group the
/// twelve leader-bound names (`pg_`, `val`, `set_config`,
/// `esuyo_`), word-checked only when a trigger fires — plus a
/// `for` word followed within a few words by a locking strength.
/// On an ordinary read every search misses and the statement is
/// decided without any further pass; measured ABBA on
/// `classify_query` (round 2) this keeps the classifier within
/// +2% of main, where the round-1 per-word token pass and a
/// twelve-find version both measured ~+100% on short statements
/// (per-call find overhead dominates at this size).
/// The filter is a superset of the lexer scan's hits (it also
/// fires on matches inside literals and comments, and on `for`
/// separated from its strength by comment words); the lexer scan
/// then decides exactly. A miss here must never hide a lexer hit:
/// every lexer token is a contiguous ASCII word in the lowercased
/// text, and a locking clause's strength word follows its `for`
/// somewhere later in the statement (the scan after `for` is
/// uncapped: a comment between `FOR` and its strength may contain
/// arbitrarily many words — round-3 blocker 2).
fn side_effect_prefilter_hit(lower: &str) -> bool {
    // Trigger substrings first: five finds decide an ordinary read
    // (each `str::find` call costs more than its scan on short
    // statements, so the twelve names are grouped by a shared
    // trigger and word-checked only when the trigger fires).
    if lower.contains("pg_")
        && (lower_has_word(lower, "pg_notify")
            || lower_has_word(lower, "pg_cancel_backend")
            || lower_has_word(lower, "pg_terminate_backend"))
    {
        return true;
    }
    if lower.contains("val")
        && (lower_has_word(lower, "nextval")
            || lower_has_word(lower, "setval")
            || lower_has_word(lower, "currval")
            || lower_has_word(lower, "lastval"))
    {
        return true;
    }
    if lower_has_word(lower, "set_config") {
        return true;
    }
    if lower.contains("esuyo_")
        && (lower_has_word(lower, "esuyo_promote")
            || lower_has_word(lower, "esuyo_demote")
            || lower_has_word(lower, "esuyo_compact")
            || lower_has_word(lower, "esuyo_admin"))
    {
        return true;
    }
    let b = lower.as_bytes();
    let is_word = |c: u8| c.is_ascii_alphanumeric() || c == b'_';
    let mut from = 0usize;
    while let Some(pos) = lower[from..].find("for") {
        let start = from + pos;
        let end = start + 3;
        let before_ok =
            start == 0 || !(b[start - 1].is_ascii_alphanumeric() || b[start - 1] == b'_');
        let after_ok = end >= b.len() || !is_word(b[end]);
        from = end;
        if !(before_ok && after_ok) {
            continue;
        }
        // Following words until a locking strength or the end:
        // uncapped, because a comment between FOR and its strength
        // may contain arbitrarily many words (`FOR /* one two
        // three four five */ UPDATE`, round-3 blocker 2 — the
        // round-2 four-word cap missed those and the locking
        // clause ran on a replica). Scanning to the end can only
        // over-trigger; the lexer scan decides adjacency for real.
        let mut i = end;
        while i < b.len() {
            while i < b.len() && !is_word(b[i]) {
                i += 1;
            }
            let ws = i;
            while i < b.len() && is_word(b[i]) {
                i += 1;
            }
            if ws == i {
                break;
            }
            let w = &lower[ws..i];
            if matches!(w, "update" | "share" | "no" | "key") {
                return true;
            }
        }
    }
    false
}

/// `$tag$` at `start` (tag rules as in `split_statements`):
/// returns the tag length including both `$`s.
fn dollar_tag_len(bytes: &[u8], start: usize) -> Option<usize> {
    let mut i = start + 1;
    if i < bytes.len() && bytes[i] == b'$' {
        return Some(i - start + 1);
    }
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'$' {
            return Some(i - start + 1);
        }
        if !(b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80) {
            return None;
        }
        i += 1;
    }
    None
}

/// Whether a read-shaped statement carries a side effect or a row
/// lock that only the leader may perform: a call to a
/// [`LEADER_BOUND_READ_FNS`] function in any position (select list,
/// WHERE, CASE, FROM, subquery, CTE body, …), or a locking clause
/// (`FOR UPDATE` / `FOR SHARE` / `FOR NO KEY UPDATE` /
/// `FOR KEY SHARE`, with optional `OF … NOWAIT|SKIP LOCKED` tail),
/// whose locks must be taken on the leader that owns the rows.
///
/// Two stages. The cheap pre-filter on the shared lowercase copy
/// decides ordinary reads outright. On a hit, one lexer pass —
/// the same state machine as `split_statements` (Normal / string /
/// quoted identifier / line comment / nested block comment /
/// dollar-quoted string) — collects the statement's real word
/// tokens: contents of string and dollar literals and of comments
/// are not tokens (so a literal containing `'--'` or `'/*'` cannot
/// desync comment handling, and text like `note = 'FOR UPDATE'`
/// stays a read), while quoted-identifier contents are tokens (so
/// `"pg_notify"(...)` is still caught, as on main). The lock in
/// `FOR /*x*/ UPDATE` survives because comment contents yield no
/// token between `FOR` and `UPDATE`.
fn mentions_side_effecting_read(sql: &str, lower: &str) -> bool {
    if !side_effect_prefilter_hit(lower) {
        return false;
    }
    #[derive(PartialEq)]
    enum State {
        Normal,
        Single,
        /// `E'...'` escape string: `\` escapes the next byte, so
        /// `E'it\'s --'` does not close at the escaped quote and
        /// the `--` inside it starts no comment (round-3
        /// blocker 1; the engine lexes these via `escape_string`).
        SingleEscape,
        Double,
        LineComment,
        BlockComment(usize),
        Dollar(Vec<u8>),
    }
    let b = sql.as_bytes();
    let is_word = |c: u8| c.is_ascii_alphanumeric() || c == b'_';
    // `E'...'` prefix at a quote at `i`: a lone `e`/`E` immediately
    // before the quote, at a token boundary (not `name'...'`).
    let is_escape_string =
        |i: usize| i > 0 && (b[i - 1] == b'e' || b[i - 1] == b'E') && (i < 2 || !is_word(b[i - 2]));
    let mut tokens: Vec<(usize, usize)> = Vec::new();
    let mut state = State::Normal;
    let mut i = 0usize;
    while i < b.len() {
        match &state {
            State::Normal => {
                let c = b[i];
                if c == b'\'' {
                    state = if is_escape_string(i) {
                        State::SingleEscape
                    } else {
                        State::Single
                    };
                    i += 1;
                } else if c == b'"' {
                    state = State::Double;
                    i += 1;
                } else if c == b'-' && b.get(i + 1) == Some(&b'-') {
                    state = State::LineComment;
                    i += 2;
                } else if c == b'/' && b.get(i + 1) == Some(&b'*') {
                    state = State::BlockComment(1);
                    i += 2;
                } else if c == b'$' {
                    if let Some(tag_len) = dollar_tag_len(b, i) {
                        state = State::Dollar(b[i..i + tag_len].to_vec());
                        i += tag_len;
                    } else {
                        i += 1;
                    }
                } else if is_word(c) {
                    let start = i;
                    while i < b.len() && is_word(b[i]) {
                        i += 1;
                    }
                    tokens.push((start, i));
                } else {
                    i += 1;
                }
            }
            State::Single => {
                if b[i] == b'\'' {
                    if b.get(i + 1) == Some(&b'\'') {
                        i += 2;
                    } else {
                        state = State::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            State::SingleEscape => {
                if b[i] == b'\\' {
                    i = (i + 2).min(b.len());
                } else if b[i] == b'\'' {
                    if b.get(i + 1) == Some(&b'\'') {
                        i += 2;
                    } else {
                        state = State::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            State::Double => {
                if b[i] == b'"' {
                    if b.get(i + 1) == Some(&b'"') {
                        i += 2;
                    } else {
                        state = State::Normal;
                        i += 1;
                    }
                } else if is_word(b[i]) {
                    let start = i;
                    while i < b.len() && is_word(b[i]) {
                        i += 1;
                    }
                    tokens.push((start, i));
                } else {
                    i += 1;
                }
            }
            State::LineComment => {
                if b[i] == b'\n' {
                    state = State::Normal;
                }
                i += 1;
            }
            State::BlockComment(depth) => {
                if b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
                    state = State::BlockComment(*depth + 1);
                    i += 2;
                } else if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
                    let d = *depth - 1;
                    state = if d == 0 {
                        State::Normal
                    } else {
                        State::BlockComment(d)
                    };
                    i += 2;
                } else {
                    i += 1;
                }
            }
            State::Dollar(tag) => {
                if b[i..].starts_with(tag) {
                    i += tag.len();
                    state = State::Normal;
                } else {
                    i += 1;
                }
            }
        }
    }
    let mut prev: Option<(usize, usize)> = None;
    for (start, end) in tokens {
        let word = &b[start..end];
        if LEADER_BOUND_READ_FNS
            .iter()
            .any(|name| word_eq_ci(word, name))
        {
            return true;
        }
        if let Some((ps, pe)) = prev {
            if word_eq_ci(&b[ps..pe], "for")
                && (word_eq_ci(word, "update")
                    || word_eq_ci(word, "share")
                    || word_eq_ci(word, "no")
                    || word_eq_ci(word, "key"))
            {
                return true;
            }
        }
        prev = Some((start, end));
    }
    false
}

/// Whether `sql` is a read-shaped statement that the side-effect
/// scan binds to the leader (a `pg_notify`/sequence/state call or
/// a locking clause in any position). The gateway session uses
/// this to refuse such a statement inside a transaction pinned
/// to a replica (round-3 blocker 3): executing it there would
/// publish or lock on the wrong node. Write-first-word statements
/// (INSERT, NOTIFY, …) are not reads and return false here; a
/// COPY counts only in its read (TO STDOUT) form.
pub(crate) fn is_side_effecting_read_stmt(sql: &str) -> bool {
    let s = strip_leading_comments(sql);
    let (word, _) = first_word(s);
    match word.as_str() {
        "" | "SELECT" | "VALUES" | "WITH" | "SHOW" | "EXPLAIN" => {}
        "COPY" => {
            if !copy_to_stdout_is_read(s) {
                return false;
            }
        }
        _ => return false,
    }
    let lower = s.to_ascii_lowercase();
    mentions_side_effecting_read(s, &lower)
}

/// Whether a COPY statement is the read-only export form
/// `COPY <table|query> TO STDOUT [WITH ...]` (R8-3). The direction
/// keyword is found by a quote/comment-aware scan at parenthesis
/// depth 0, so the FROM inside `COPY (SELECT ... FROM t) TO STDOUT`
/// is not mistaken for the COPY direction. The SUBSCRIBE streaming
/// form also spells TO STDOUT but must stay leader-bound (Write).
fn copy_to_stdout_is_read(sql: &str) -> bool {
    if contains_word(&sql.to_ascii_lowercase(), "subscribe") {
        return false;
    }
    let words = top_level_words(sql);
    for (idx, w) in words.iter().enumerate() {
        if w == "to" {
            return words.get(idx + 1).is_some_and(|n| n == "stdout");
        }
        if w == "from" {
            return false;
        }
    }
    false
}

/// Lowercased word tokens at parenthesis depth 0, skipping string
/// literals, quoted identifiers and comments.
fn top_level_words(sql: &str) -> Vec<String> {
    let b = sql.as_bytes();
    let mut words = Vec::new();
    let mut depth: i32 = 0;
    let mut i = 0usize;
    while i < b.len() {
        match b[i] {
            b'\'' => {
                // `E'...'` escape string: `\` skips the next byte.
                let escape = i > 0
                    && (b[i - 1] == b'e' || b[i - 1] == b'E')
                    && (i < 2 || !(b[i - 2].is_ascii_alphanumeric() || b[i - 2] == b'_'));
                i += 1;
                while i < b.len() {
                    if escape && b[i] == b'\\' {
                        i = (i + 2).min(b.len());
                        continue;
                    }
                    if b[i] == b'\'' {
                        if b.get(i + 1) == Some(&b'\'') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'"' => {
                i += 1;
                while i < b.len() {
                    if b[i] == b'"' {
                        if b.get(i + 1) == Some(&b'"') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'-' if b.get(i + 1) == Some(&b'-') => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(b.len());
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth -= 1;
                i += 1;
            }
            c if depth == 0 && (c.is_ascii_alphabetic() || c == b'_') => {
                let start = i;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
                words.push(sql[start..i].to_ascii_lowercase());
            }
            _ => {
                i += 1;
            }
        }
    }
    words
}

/// Classify one SQL statement (already split if multi-statement).
pub fn classify_one(sql: &str) -> Class {
    let s = strip_leading_comments(sql);
    let (word, rest) = first_word(s);
    let upper_rest = rest.to_ascii_uppercase();
    // One shared lowercase copy for every read-shaped arm and the
    // side-effect pre-filter below (main made two). Write-shaped
    // first words never reach the pre-filter and pay nothing.
    let lower = if matches!(
        word.as_str(),
        "" | "SELECT" | "VALUES" | "WITH" | "SHOW" | "EXPLAIN" | "COPY"
    ) {
        s.to_ascii_lowercase()
    } else {
        String::new()
    };
    let class = match word.as_str() {
        "" => Class::Read,
        // Admin/promote-like esuyo_* calls are leader-bound by the
        // side-effect footer below (word scan), as on every other
        // read shape; the SELECT arm no longer pays four substring
        // searches of its own for them.
        "SELECT" | "VALUES" => Class::Read,
        "WITH" => {
            if contains_word(&lower, "insert")
                || contains_word(&lower, "update")
                || contains_word(&lower, "delete")
            {
                Class::Write
            } else {
                Class::Read
            }
        }
        "SHOW" | "EXPLAIN" => Class::Read,
        "BEGIN" => Class::Begin {
            read_only: upper_rest.contains("READ ONLY"),
        },
        "START" => {
            let (w2, _) = first_word(rest.trim_start());
            if w2 == "TRANSACTION" {
                Class::Begin {
                    read_only: upper_rest.contains("READ ONLY"),
                }
            } else {
                Class::Write
            }
        }
        "COMMIT" | "END" => Class::Commit,
        "ROLLBACK" => {
            let (w2, _) = first_word(rest.trim_start());
            if w2 == "TO" {
                // ROLLBACK TO SAVEPOINT: stays in the transaction.
                Class::Write
            } else {
                Class::Rollback
            }
        }
        "SET" | "RESET" => Class::Session,
        "DISCARD" | "DEALLOCATE" => Class::Session,
        // R8-3: COPY ... TO STDOUT is a read (export); every other
        // COPY form (FROM STDIN/file, TO file/PROGRAM, and the
        // SUBSCRIBE streaming form) is a write and stays leader-bound.
        "COPY" => {
            if copy_to_stdout_is_read(s) {
                Class::Read
            } else {
                Class::Write
            }
        }
        "INSERT" | "CREATE" | "DROP" | "ALTER" | "UPDATE" | "DELETE" | "TRUNCATE" | "GRANT"
        | "REVOKE" | "VACUUM" | "ANALYZE" | "CLUSTER" | "REINDEX" | "COMMENT" | "LOCK"
        | "REFRESH" | "MERGE" | "PREPARE" | "EXECUTE" | "CALL" | "DO" | "LISTEN" | "UNLISTEN"
        | "NOTIFY" | "CHECKPOINT" | "BACKUP" => Class::Write,
        _ => Class::Write,
    };
    if class.is_read() && mentions_side_effecting_read(s, &lower) {
        Class::Write
    } else {
        class
    }
}

/// Classify a (possibly multi-statement) simple-query string: any
/// write/transaction statement makes the whole batch leader-bound.
pub fn classify_query(sql: &str) -> Class {
    let pieces = split_statements(sql);
    if pieces.is_empty() {
        return Class::Read;
    }
    let mut result = Class::Read;
    for piece in &pieces {
        match classify_one(piece) {
            Class::Write => return Class::Write,
            Class::Begin { .. } | Class::Commit | Class::Rollback => {
                // Multi-statement batches containing tx control go to
                // the leader whole (pinning is per-batch; see docs).
                return Class::Write;
            }
            Class::Session => result = Class::Session,
            Class::Read => {}
        }
    }
    result
}

/// Split on top-level semicolons, respecting strings, quoted
/// identifiers, line/block comments and dollar-quoting.
pub fn split_statements(sql: &str) -> Vec<String> {
    #[derive(PartialEq)]
    enum State {
        Normal,
        Single,
        /// `E'...'` escape string (`\'` does not close it), as in
        /// `mentions_side_effecting_read` (round-3 blocker 1).
        SingleEscape,
        Double,
        LineComment,
        BlockComment(usize),
        Dollar(Vec<u8>),
    }
    fn dollar_tag_len(bytes: &[u8], start: usize) -> Option<usize> {
        // $tag$ where tag is [A-Za-z_\x80-\xff][A-Za-z0-9_\x80-\xff]* or empty
        let mut i = start + 1;
        if i < bytes.len() && bytes[i] == b'$' {
            return Some(i - start + 1);
        }
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'$' {
                return Some(i - start + 1);
            }
            if !(b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80) {
                return None;
            }
            i += 1;
        }
        None
    }
    let bytes = sql.as_bytes();
    let mut state = State::Normal;
    let mut pieces = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        match &state {
            State::Normal => {
                let b = bytes[i];
                if b == b'\'' {
                    // Lone `e`/`E` immediately before the quote at
                    // a token boundary opens an escape string.
                    let escape = i > 0
                        && (bytes[i - 1] == b'e' || bytes[i - 1] == b'E')
                        && (i < 2
                            || !(bytes[i - 2].is_ascii_alphanumeric() || bytes[i - 2] == b'_'));
                    state = if escape {
                        State::SingleEscape
                    } else {
                        State::Single
                    };
                    i += 1;
                } else if b == b'"' {
                    state = State::Double;
                    i += 1;
                } else if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
                    state = State::LineComment;
                    i += 2;
                } else if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    state = State::BlockComment(1);
                    i += 2;
                } else if b == b'$' {
                    if let Some(tag_len) = dollar_tag_len(bytes, i) {
                        state = State::Dollar(bytes[i..i + tag_len].to_vec());
                        i += tag_len;
                    } else {
                        i += 1;
                    }
                } else if b == b';' {
                    let piece = sql[start..i].trim();
                    if !piece.is_empty() {
                        pieces.push(piece.to_string());
                    }
                    i += 1;
                    start = i;
                } else {
                    i += 1;
                }
            }
            State::Single => {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                    } else {
                        state = State::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            State::SingleEscape => {
                if bytes[i] == b'\\' {
                    i = (i + 2).min(bytes.len());
                } else if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                    } else {
                        state = State::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            State::Double => {
                if bytes[i] == b'"' {
                    if bytes.get(i + 1) == Some(&b'"') {
                        i += 2;
                    } else {
                        state = State::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            State::LineComment => {
                if bytes[i] == b'\n' {
                    state = State::Normal;
                }
                i += 1;
            }
            State::BlockComment(depth) => {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    state = State::BlockComment(*depth + 1);
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    let d = *depth - 1;
                    state = if d == 0 {
                        State::Normal
                    } else {
                        State::BlockComment(d)
                    };
                    i += 2;
                } else {
                    i += 1;
                }
            }
            State::Dollar(tag) => {
                if bytes[i..].starts_with(tag) {
                    i += tag.len();
                    state = State::Normal;
                } else {
                    i += 1;
                }
            }
        }
    }
    let piece = sql[start..].trim();
    if !piece.is_empty() {
        pieces.push(piece.to_string());
    }
    pieces
}

/// Parse `SET [LOCAL|SESSION] <name> [=|TO] <value>` into
/// (lowercased name, unquoted value).
pub fn parse_set_assignment(sql: &str) -> Option<(String, String)> {
    let s = strip_leading_comments(sql);
    let (word, mut rest) = first_word(s);
    if word != "SET" {
        return None;
    }
    for _ in 0..2 {
        let (w, after) = first_word(rest.trim_start());
        if w == "LOCAL" || w == "SESSION" {
            rest = after;
        } else {
            break;
        }
    }
    let (name, after_name) = next_token(rest);
    if name.is_empty() {
        return None;
    }
    let mut value_part = after_name.trim_start();
    if let Some(stripped) = value_part.strip_prefix('=') {
        value_part = stripped;
    } else {
        let (w, after) = first_word(value_part);
        if w == "TO" {
            value_part = after;
        }
    }
    let value = value_part.trim().trim_end_matches(';').trim();
    let unquoted = if value.len() >= 2 && value.starts_with('\'') && value.ends_with('\'') {
        value[1..value.len() - 1].replace("''", "'")
    } else {
        value.to_string()
    };
    Some((name.to_ascii_lowercase(), unquoted))
}

/// A client-supplied session-identity statement
/// (`SET SESSION AUTHORIZATION ...` / `RESET SESSION
/// AUTHORIZATION` / `DISCARD ALL`). The gateway owns client
/// identity (it applies the authenticated role itself, with the
/// engine's FLOOR form, on each backend connection), so these are
/// never blindly forwarded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionAuthorization {
    /// `SET SESSION AUTHORIZATION <name>` (the FLOOR form maps
    /// here too: the name is what the identity check applies).
    Named(String),
    /// `SET SESSION AUTHORIZATION DEFAULT` /
    /// `RESET SESSION AUTHORIZATION` (restore the login user)
    DefaultRestore,
    /// `DISCARD ALL`
    DiscardAll,
    /// Opens like an identity change but the shared tokenizer
    /// cannot reduce it to exactly one form above; the gateway
    /// fails closed and refuses it.
    Malformed,
}

/// Classify a single statement as a session-authorization
/// statement, or `None` if it is not one. Tokenization is the
/// engine's own (`crate::sql::roles::session_authorization_form`
/// over the same `lex` the engine executes with), so comment,
/// quoting or whitespace placements cannot make the gateway see a
/// different statement than the engine will run.
pub fn session_authorization_target(sql: &str) -> Option<SessionAuthorization> {
    use crate::sql::roles::SsaForm;
    match crate::sql::roles::session_authorization_form(sql) {
        Ok(Some(SsaForm::Named(name))) | Ok(Some(SsaForm::Floored(name))) => {
            Some(SessionAuthorization::Named(name))
        }
        Ok(Some(SsaForm::DefaultRestore)) => Some(SessionAuthorization::DefaultRestore),
        Ok(Some(SsaForm::DiscardAll)) => Some(SessionAuthorization::DiscardAll),
        Ok(None) => None,
        Err(()) => Some(SessionAuthorization::Malformed),
    }
}

// ---------------------------------------------------------------------
// Gateway-answered virtual queries
// ---------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VirtualQuery {
    /// `SHOW esuyo.consistency`
    ConsistencyShow,
    /// `SET esuyo.consistency = ...` (parsed mode, if valid)
    ConsistencySet(Option<Consistency>),
    /// `RESET esuyo.consistency`
    ConsistencyReset,
    /// `SHOW esuyo_gateway`
    GatewayShow,
    /// `SELECT * FROM esuyo_gateway_nodes`
    GatewayNodes,
    /// `SELECT * FROM esuyo_gateway`
    GatewayStatus,
}

/// Detect statements the gateway answers itself (never forwarded).
/// Only single statements qualify; multi-statement batches that merely
/// contain one are forwarded whole (documented limitation).
pub fn detect_virtual(sql: &str) -> Option<VirtualQuery> {
    let pieces = split_statements(sql);
    if pieces.len() != 1 {
        return None;
    }
    let piece = &pieces[0];
    let s = strip_leading_comments(piece);
    let (word, rest) = first_word(s);
    match word.as_str() {
        "SHOW" => {
            let (name, _) = next_token(rest);
            match name.to_ascii_lowercase().as_str() {
                "esuyo.consistency" => Some(VirtualQuery::ConsistencyShow),
                "esuyo_gateway" => Some(VirtualQuery::GatewayShow),
                _ => None,
            }
        }
        "SET" => {
            let (name, value) = parse_set_assignment(piece)?;
            if name == "esuyo.consistency" {
                Some(VirtualQuery::ConsistencySet(Consistency::parse(&value)))
            } else {
                None
            }
        }
        "RESET" => {
            let mut r = rest.trim_start();
            for _ in 0..2 {
                let (w, after) = first_word(r);
                if w == "LOCAL" || w == "SESSION" {
                    r = after.trim_start();
                } else {
                    break;
                }
            }
            let (name, _) = next_token(r);
            if name.eq_ignore_ascii_case("esuyo.consistency") {
                Some(VirtualQuery::ConsistencyReset)
            } else {
                None
            }
        }
        "SELECT" => {
            let lower = s.to_ascii_lowercase();
            if lower.contains("from esuyo_gateway_nodes") {
                Some(VirtualQuery::GatewayNodes)
            } else if lower.contains("from esuyo_gateway") {
                Some(VirtualQuery::GatewayStatus)
            } else {
                None
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_subscribe_is_leader_bound() {
        // PUBSUB design D5: v1 routes subscriptions to the leader. COPY is
        // already Class::Write, so a SUBSCRIBE COPY is leader-bound without
        // a new routing class (design correction, task 8).
        assert_eq!(
            classify_query(
                "COPY (SELECT * FROM trades WHERE sym IN ('A')) TO STDOUT \
                 WITH (FORMAT binary, SUBSCRIBE)"
            ),
            Class::Write
        );
    }

    #[test]
    fn classify_basics() {
        assert_eq!(classify_one("SELECT * FROM t"), Class::Read);
        assert_eq!(
            classify_one("  -- hi\n INSERT INTO t VALUES (1)"),
            Class::Write
        );
        assert_eq!(
            classify_one("/* outer /* inner */ still */ UPDATE t SET x=1"),
            Class::Write
        );
        assert_eq!(
            classify_one("WITH x AS (SELECT 1) SELECT * FROM x"),
            Class::Read
        );
        assert_eq!(
            classify_one("WITH x AS (SELECT 1) DELETE FROM t RETURNING *"),
            Class::Write
        );
        // Bare DELETE is a write (design §1.1: no classify change —
        // DELETE joins INSERT/... in the Write arm, task 2 test).
        assert_eq!(classify_one("DELETE FROM t WHERE n > 1"), Class::Write);
        // BACKUP is a node-local admin statement: leader-bound like
        // other admin writes (never served as a replica read).
        assert_eq!(
            classify_one("BACKUP TO '/var/backups/esuyo-1'"),
            Class::Write
        );
        assert_eq!(
            classify_one("backup to '/x' incremental from '/y'"),
            Class::Write
        );
        assert_eq!(classify_one("delete from t"), Class::Write);
        assert_eq!(classify_one("SHOW application_name"), Class::Read);
        assert_eq!(classify_one("EXPLAIN SELECT 1"), Class::Read);
        assert_eq!(
            classify_one("BEGIN READ ONLY"),
            Class::Begin { read_only: true }
        );
        assert_eq!(
            classify_one("START TRANSACTION"),
            Class::Begin { read_only: false }
        );
        assert_eq!(classify_one("COMMIT"), Class::Commit);
        assert_eq!(classify_one("ROLLBACK"), Class::Rollback);
        assert_eq!(classify_one("SET x = 1"), Class::Session);
        assert_eq!(classify_one("SELECT esuyo_promote()"), Class::Write);
        assert_eq!(
            classify_one("SELECT esuyo_wait_for_seq(3, 100)"),
            Class::Read
        );
        assert_eq!(classify_one("SAMPLE nonsense"), Class::Write); // unknown -> leader
                                                                   // R8-3: COPY ... TO STDOUT is a read (read-only roles may
                                                                   // export); the FROM inside the parenthesized query is not
                                                                   // the COPY direction.
        assert_eq!(classify_one("COPY t TO STDOUT"), Class::Read);
        assert_eq!(
            classify_one("COPY (SELECT a FROM t WHERE b = 'x FROM y') TO STDOUT WITH (FORMAT csv)"),
            Class::Read
        );
        assert_eq!(classify_one("copy t (a, b) to stdout"), Class::Read);
        assert_eq!(classify_query("SELECT 1; SELECT 2"), Class::Read);
        assert_eq!(
            classify_query("SELECT 1; INSERT INTO t VALUES (1)"),
            Class::Write
        );
    }

    #[test]
    fn sequence_functions_are_writes_even_in_select_and_cte() {
        // nextval/setval are leader-bound even though PostgreSQL spells
        // them as SELECT expressions: the allocator and its WAL live on
        // the leader (design §10.6/§18). A replica would refuse them.
        assert_eq!(classify_one("SELECT nextval('t_id_seq')"), Class::Write);
        assert_eq!(classify_one("select NEXTVAL('t_id_seq')"), Class::Write);
        assert_eq!(classify_one("SELECT setval('t_id_seq', 7)"), Class::Write);
        assert_eq!(
            classify_one("/* c */ SELECT pg_catalog.nextval('t_id_seq')"),
            Class::Write
        );
        assert_eq!(
            classify_one("WITH n AS (SELECT nextval('s')) SELECT * FROM n"),
            Class::Write
        );
        assert_eq!(classify_one("SELECT 1 + nextval('s') AS n"), Class::Write);
        // currval/lastval read session-local allocator state, so they
        // must stay on the same (leader) backend that served the
        // nextval.
        assert_eq!(classify_one("SELECT currval('t_id_seq')"), Class::Write);
        assert_eq!(classify_one("SELECT lastval()"), Class::Write);
        // A name that merely ends in "nextval" is not a call site...
        assert_eq!(classify_one("SELECT my_nextval FROM t"), Class::Read);
        // ...and neither is the name inside a string literal: the
        // lexer scan does not tokenize literal contents (round 2;
        // round 1 conservatively routed it to the leader). A quoted
        // identifier still counts, as on main.
        assert_eq!(classify_one("SELECT 'nextval'"), Class::Read);
        assert_eq!(classify_one("SELECT \"nextval\" FROM t"), Class::Write);
        assert_eq!(
            classify_query("SELECT 1; SELECT setval('s', 2)"),
            Class::Write
        );
        // No panic on empty input or a call site at offset zero.
        assert!(!mentions_side_effecting_read("", ""));
        assert!(mentions_side_effecting_read(
            "nextval('s')",
            &"nextval('s')".to_ascii_lowercase()
        ));
        assert!(mentions_side_effecting_read(
            "SELECT \"nextval\" FROM t",
            &"SELECT \"nextval\" FROM t".to_ascii_lowercase()
        ));
    }

    #[test]
    fn pg_notify_and_other_side_effecting_fns_are_writes_in_any_position() {
        // #680: pg_notify publishes to the serving node's hub, so on
        // a replica the notification is silently lost. Every
        // position a client can spell it in is leader-bound.
        for sql in [
            "SELECT pg_notify('c', 'm')",
            "select PG_NOTIFY('c', 'm')",
            "SELECT pg_catalog.pg_notify('c', 'm')",
            "SELECT pg_notify('c', sym) FROM t",
            "SELECT * FROM t WHERE pg_notify('c', 'm') = ''",
            "SELECT CASE WHEN sym = 'A' THEN pg_notify('c', 'm') END FROM t",
            "SELECT * FROM (SELECT pg_notify('c', 'm') AS n) s",
            "WITH x AS (SELECT pg_notify('c', 'm') AS n) SELECT * FROM x",
            "SELECT * FROM pg_notify('c', 'm')",
            "VALUES (pg_notify('c', 'm'))",
            "SELECT 1 + length(pg_notify('c', 'm'))",
            "COPY (SELECT pg_notify('c', sym) FROM t) TO STDOUT",
            "EXPLAIN ANALYZE SELECT pg_notify('c', 'm')",
            "SELECT set_config('a.b', '1', false)",
            "SELECT set_config('a.b', 'x' || '1', false), 2",
            "SELECT pg_catalog.set_config('a.b', '1', true)",
            "SELECT pg_cancel_backend(1234)",
            "SELECT pg_terminate_backend(1234)",
            "WITH x AS (SELECT 1) SELECT esuyo_promote() FROM x",
        ] {
            assert_eq!(classify_one(sql), Class::Write, "sql={sql}");
        }
        // Multi-statement batch: the side effect in any piece binds
        // the whole batch (and a write is never a retryable read, so
        // a notification cannot be published twice by a retry).
        assert_eq!(
            classify_query("SELECT 1; SELECT pg_notify('c', 'm')"),
            Class::Write
        );
        assert!(!classify_one("SELECT pg_notify('c', 'm')").is_retryable_read());
        // A quoted function name is still the function.
        assert_eq!(classify_one("SELECT \"pg_notify\"('c', 'm')"), Class::Write);
    }

    #[test]
    fn literals_do_not_desync_the_scan() {
        // Round-2 review blockers: a literal containing `--` or
        // `/*` before the real call must not swallow it (the
        // round-1 comment skipper had no string state, so these
        // classified Read and the notification was lost on a
        // replica). One lexer state machine now decides.
        for sql in [
            "SELECT '--', pg_notify('c', 'm')",
            "SELECT '/*', pg_notify('c', 'm')",
            "SELECT 'a--b', pg_notify('c', 'm')",
            "SELECT \"a--b\", pg_notify('c', 'm')",
            "SELECT $tag$/*$tag$, pg_notify('c', 'm')",
            "SELECT '$x$--$x$', pg_notify('c', 'm')",
            "SELECT '--', 1 FROM t FOR UPDATE",
            "SELECT '/*', 1 FROM t FOR SHARE",
            "SELECT '--', set_config('a.b', '1', false)",
            "SELECT '/*', lastval()",
            "SELECT '--', nextval('s')",
            "SELECT 'it''s --', pg_notify('c', 'm')",
            "SELECT '--', pg_notify('c', 'm') FROM t FOR UPDATE",
        ] {
            assert_eq!(classify_one(sql), Class::Write, "sql={sql}");
        }
        // The same literals as ordinary data stay replica reads:
        // contents of string/dollar literals and comments are not
        // call sites or locking clauses.
        for sql in [
            "SELECT 'pg_notify'",
            "SELECT 'FOR UPDATE', 1",
            "SELECT * FROM t WHERE note = 'FOR UPDATE'",
            "SELECT * FROM t WHERE note = 'pg_notify'",
            "SELECT $$pg_notify$$",
            "SELECT $x$FOR UPDATE$x$",
            "SELECT '--', 1",
            "SELECT '/*', sym FROM t",
        ] {
            assert_eq!(classify_one(sql), Class::Read, "sql={sql}");
        }
    }

    #[test]
    fn escape_strings_and_long_comment_locks_classify() {
        // Round-3 blocker 1: `E'...'` escape strings. The escaped
        // quote must not close the literal, so a `--` or `/*`
        // inside it starts no comment over the real call.
        for sql in [
            "SELECT E'it\\'s --', pg_notify('c', 'm')",
            "SELECT E'it\\'s /*', pg_notify('c', 'm')",
            "SELECT E'--', pg_notify('c', 'm')",
            "select e'it\\'s --', pg_notify('c', 'm')",
            "SELECT E'it\\'s --', 1 FROM t FOR UPDATE",
            "SELECT E'it\\'s /*', set_config('a.b', '1', false)",
            "SELECT E'a\\'--b', lastval()",
            "SELECT E'\\'\\'--', pg_notify('c', 'm')",
            "SELECT 'plain\\', pg_notify('c', 'm')",
        ] {
            assert_eq!(classify_one(sql), Class::Write, "sql={sql}");
        }
        // The splitter honours the same escape: the `;` after the
        // escaped quote is still inside the literal.
        assert_eq!(
            split_statements("SELECT E'a\\';b'; SELECT 2"),
            ["SELECT E'a\\';b'", "SELECT 2"]
        );
        assert_eq!(
            classify_query("SELECT E'a\\';b', pg_notify('c', 'm'); SELECT 2"),
            Class::Write
        );
        // Escape-string contents are literal data: no tokens.
        for sql in [
            "SELECT E'pg_notify'",
            "SELECT E'it\\'s FOR UPDATE'",
            "SELECT E'FOR UPDATE'",
        ] {
            assert_eq!(classify_one(sql), Class::Read, "sql={sql}");
        }

        // Round-3 blocker 2: the FOR pre-filter must not give up
        // after four words — comment words between FOR and the
        // strength are unbounded.
        for sql in [
            "SELECT * FROM t FOR /* one two three four five */ UPDATE",
            "SELECT * FROM t FOR /* a b c d e f g h */ SHARE",
            "SELECT * FROM t FOR -- one two three four five\n UPDATE",
            "SELECT * FROM t FOR /* one /* nested two */ three four five six */ NO KEY UPDATE",
            "SELECT * FROM t FOR/*no spaces here in this comment*/UPDATE",
            "SELECT pg_is_in_recovery() FROM t FOR /* 1 2 3 4 5 6 7 8 9 10 */ KEY SHARE",
        ] {
            assert_eq!(classify_one(sql), Class::Write, "sql={sql}");
        }
        // is_side_effecting_read_stmt (the session refusal flag):
        // read shapes with a scan hit only.
        assert!(is_side_effecting_read_stmt("SELECT pg_notify('c','m')"));
        assert!(is_side_effecting_read_stmt(
            "COPY (SELECT pg_notify('c', sym) FROM t) TO STDOUT"
        ));
        assert!(!is_side_effecting_read_stmt("SELECT * FROM t"));
        assert!(!is_side_effecting_read_stmt("INSERT INTO t VALUES (1)"));
        assert!(!is_side_effecting_read_stmt("NOTIFY c, 'm'"));
        assert!(!is_side_effecting_read_stmt("COPY t FROM STDIN"));
        assert!(is_side_effecting_read_stmt(
            "SELECT * FROM t FOR /* one two three four five */ UPDATE"
        ));
    }

    #[test]
    fn locking_clauses_and_ordinary_reads_classify() {
        // SELECT ... FOR UPDATE/SHARE take row locks on the serving
        // node; only the leader's locks exclude the leader's other
        // writers, so every locking-clause spelling is leader-bound.
        for sql in [
            "SELECT * FROM t FOR UPDATE",
            "SELECT * FROM t FOR SHARE",
            "SELECT * FROM t FOR NO KEY UPDATE",
            "SELECT * FROM t FOR KEY SHARE",
            "SELECT * FROM t FOR UPDATE OF t NOWAIT",
            "SELECT * FROM t FOR SHARE OF t SKIP LOCKED",
            "select * from t for update nowait",
            "SELECT * FROM t /*x*/ FOR /*x*/ UPDATE",
            "WITH x AS (SELECT * FROM t) SELECT * FROM x FOR UPDATE",
            "SELECT pg_notify('c', 'm') FROM t FOR UPDATE",
        ] {
            assert_eq!(classify_one(sql), Class::Write, "sql={sql}");
        }
        // Ordinary reads stay reads: no side-effecting token, no
        // leader round trip. Volatile-but-observational functions
        // included — they mutate nothing outside the statement.
        for sql in [
            "SELECT * FROM t WHERE sym = 'A'",
            "SELECT random(), now(), gen_random_uuid()",
            "SELECT pg_backend_pid(), pg_listening_channels()",
            "SELECT count(*) FROM t GROUP BY sym ORDER BY 1",
            "SELECT format('%s', 'x') FROM t",
            "SELECT my_pg_notify_col, scheduled_update FROM t",
            "SELECT for_update FROM t WHERE key_no = 1",
            "WITH x AS (SELECT 1) SELECT * FROM x",
            "SELECT * FROM t WHERE note = 'updated weekly'",
            "SELECT 1 /* pg_notify('c', 'm') */",
            "SELECT * FROM t -- FOR UPDATE\nWHERE sym = 'A'",
        ] {
            assert_eq!(classify_one(sql), Class::Read, "sql={sql}");
        }
    }

    #[test]
    fn write_forms_classify_as_writes() {
        // All write spellings must be leader-bound; in-memory and
        // symbol-clustered DELETE are ordinary DELETE statements and
        // must not be mistaken for reads.
        for sql in [
            "DELETE FROM t WHERE n = 1",
            "delete from clustered_t where sym = 'A'",
            "WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d",
            "WITH u AS (UPDATE t SET n=1 RETURNING *) SELECT * FROM u",
            "ALTER TABLE t ADD COLUMN n LONG",
            "SEAL TABLE t FOR DATE '2026-12-11'",
            "COPY t FROM STDIN",
            "COPY t TO '/tmp/out.csv'",
            "COPY t TO PROGRAM 'cat'",
            "  -- leading comment\nINSERT INTO t VALUES (1)",
        ] {
            assert_eq!(classify_one(sql), Class::Write, "sql={sql}");
        }
    }

    #[test]
    fn hints_and_consistency_parse() {
        assert_eq!(extract_hint("/*+ leader */ SELECT 1"), Some(Hint::Leader));
        assert_eq!(extract_hint("SELECT /*+eventual*/ 1"), Some(Hint::Eventual));
        assert_eq!(extract_hint("SELECT 1"), None);
        assert_eq!(Consistency::parse("'seq:42'"), Some(Consistency::Seq(42)));
        assert_eq!(Consistency::parse("leader"), Some(Consistency::Leader));
        assert_eq!(Consistency::parse("bogus"), None);
        assert_eq!(Consistency::Seq(5).required_seq(9), 9);
    }

    #[test]
    fn session_authorization_detection() {
        assert_eq!(
            session_authorization_target("SET SESSION AUTHORIZATION writer"),
            Some(SessionAuthorization::Named("writer".to_string()))
        );
        assert_eq!(
            session_authorization_target("set session authorization \"Esuyo\";"),
            Some(SessionAuthorization::Named("Esuyo".to_string()))
        );
        assert_eq!(
            session_authorization_target("SET SESSION AUTHORIZATION DEFAULT"),
            Some(SessionAuthorization::DefaultRestore)
        );
        assert_eq!(
            session_authorization_target("RESET SESSION AUTHORIZATION"),
            Some(SessionAuthorization::DefaultRestore)
        );
        assert_eq!(session_authorization_target("SET ROLE writer"), None);
        assert_eq!(session_authorization_target("RESET ROLE"), None);
        assert_eq!(session_authorization_target("SET x = 1"), None);
        assert_eq!(session_authorization_target("SELECT 1"), None);
        // Comment/whitespace/case placements must classify exactly
        // as the engine tokenizes them (shared lexer).
        let named_esuyo = Some(SessionAuthorization::Named("esuyo".to_string()));
        for sql in [
            "SET SESSION AUTHORIZATION /*x*/ esuyo",
            "SET SESSION AUTHORIZATION --x\n esuyo",
            "SET SESSION AUTHORIZATION/*x*/esuyo",
            "SET /*x*/ SESSION AUTHORIZATION esuyo",
            "SET SESSION /*x*/ AUTHORIZATION esuyo",
            "SET --x\n SESSION AUTHORIZATION esuyo",
            "SET SESSION --x\n AUTHORIZATION esuyo",
            "set session authorization /*x*/ esuyo",
            "SET   SESSION\tAUTHORIZATION\tesuyo",
            "/* lead */ SET SESSION AUTHORIZATION esuyo",
            "-- lead\nSET SESSION AUTHORIZATION esuyo",
            "SET SESSION AUTHORIZATION esuyo;",
        ] {
            assert_eq!(
                session_authorization_target(sql),
                named_esuyo,
                "sql={sql:?}"
            );
        }
        for sql in [
            "SET SESSION AUTHORIZATION /*x*/ DEFAULT",
            "SET SESSION AUTHORIZATION/*x*/DEFAULT",
            "SET SESSION AUTHORIZATION --x\n DEFAULT",
            "SET SESSION AUTHORIZATION /*x*/ default",
            "RESET SESSION AUTHORIZATION /*x*/",
            "RESET /*x*/ SESSION /*x*/ AUTHORIZATION",
        ] {
            assert_eq!(
                session_authorization_target(sql),
                Some(SessionAuthorization::DefaultRestore),
                "sql={sql:?}"
            );
        }
        assert_eq!(
            session_authorization_target("DISCARD ALL"),
            Some(SessionAuthorization::DiscardAll)
        );
        assert_eq!(
            session_authorization_target("DISCARD /*x*/ ALL"),
            Some(SessionAuthorization::DiscardAll)
        );
        // Forms that open like an identity change but do not reduce
        // to one exact form fail closed.
        for sql in [
            "SET SESSION AUTHORIZATION",
            "SET SESSION AUTHORIZATION E'esuyo'",
            "SET SESSION AUTHORIZATION $$esuyo$$",
            "SET SESSION AUTHORIZATION \"esuyo\".\"x\"",
            "SET SESSION AUTHORIZATION public.esuyo",
            "SET LOCAL SESSION AUTHORIZATION esuyo",
            "SET SESSION AUTHORIZATION esuyo extra",
            "RESET SESSION AUTHORIZATION esuyo",
        ] {
            assert_eq!(
                session_authorization_target(sql),
                Some(SessionAuthorization::Malformed),
                "sql={sql:?}"
            );
        }
        // The FLOOR form maps to its target name (the session-layer
        // identity check then applies); a role literally named
        // floor must be quoted to stay a plain Named form.
        assert_eq!(
            session_authorization_target("SET SESSION AUTHORIZATION FLOOR writer"),
            Some(SessionAuthorization::Named("writer".to_string()))
        );
        assert_eq!(
            session_authorization_target("SET SESSION AUTHORIZATION \"floor\""),
            Some(SessionAuthorization::Named("floor".to_string()))
        );
        // Non-identity statements that share prefixes stay None.
        for sql in [
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
            "RESET ALL",
            "RESET SESSION AUTHORIZATIONX",
            "INSERT INTO t VALUES (1)",
            "SET timezone = 'UTC'",
        ] {
            assert_eq!(session_authorization_target(sql), None, "sql={sql:?}");
        }
    }

    #[test]
    fn virtual_detection() {
        assert_eq!(
            detect_virtual("SHOW esuyo.consistency"),
            Some(VirtualQuery::ConsistencyShow)
        );
        assert_eq!(
            detect_virtual("SET esuyo.consistency = 'eventual'"),
            Some(VirtualQuery::ConsistencySet(Some(Consistency::Eventual)))
        );
        assert_eq!(
            detect_virtual("SET esuyo.consistency TO 'seq:7'"),
            Some(VirtualQuery::ConsistencySet(Some(Consistency::Seq(7))))
        );
        assert_eq!(detect_virtual("SELECT 1; SHOW esuyo_gateway"), None);
        assert_eq!(
            detect_virtual("SELECT * FROM esuyo_gateway_nodes"),
            Some(VirtualQuery::GatewayNodes)
        );
        assert_eq!(detect_virtual("SELECT * FROM trades"), None);
        assert_eq!(
            parse_set_assignment("SET application_name = 'x'"),
            Some(("application_name".to_string(), "x".to_string()))
        );
    }

    #[test]
    fn split_respects_strings() {
        let pieces = split_statements("SELECT ';'; SELECT 2 -- ;\n; INSERT INTO t VALUES ('a;b')");
        assert_eq!(pieces.len(), 3);
    }
}
