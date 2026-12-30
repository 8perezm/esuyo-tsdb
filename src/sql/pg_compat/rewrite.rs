use super::*;

pub(crate) fn sql_may_need_rewrite(sql: &str) -> bool {
    let b = sql.as_bytes();
    let mut i = 0usize;
    while i < b.len() {
        macro_rules! any_tok {
            ($($t:expr),+ $(,)?) => {
                if $(prescan_starts(b, i, $t) ||)+ false { return true; }
            };
        }
        match b[i].to_ascii_lowercase() {
            b'p' => any_tok!(b"pg_", b"privilege"),
            b'i' => any_tok!(b"information_schema"),
            b't' => any_tok!(
                b"tableoid",
                b"tables",
                b"table_constraints",
                b"table_privileges",
                b"triggers"
            ),
            b'r' => any_tok!(
                b"regclass",
                b"regtype",
                b"regproc",
                b"routines",
                b"role_table_grants",
                b"role_column_grants",
                b"referential_constraints"
            ),
            b'o' => any_tok!(b"oid"),
            b'c' => any_tok!(
                b"current_",
                b"collate",
                b"columns",
                b"check_constraints",
                b"constraint_column_usage",
                b"column_privileges"
            ),
            b's' => any_tok!(b"session_user", b"schemata", b"statistics", b"sequences"),
            b'u' => any_tok!(b"user", b"unnest"),
            b'a' => any_tok!(
                b"acldefault",
                b"array",
                b"any(",
                b"any ",
                b"any\t",
                b"any\n",
                b"any\r",
                b"all(",
                b"all ",
                b"all\t",
                b"all\n",
                b"all\r"
            ),
            b'd' => any_tok!(b"description", b"date_part", b"distinct"),
            b'f' => any_tok!(b"format_type"),
            b'e' => any_tok!(b"expandarray", b"extract", b"exists"),
            b'g' => any_tok!(b"generate_series", b"generate_subscripts"),
            b'l' => any_tok!(b"lateral"),
            b'v' => any_tok!(b"views"),
            b'k' => any_tok!(b"key_column_usage"),
            b'(' => {
                // Subquery shape: '(' + optional whitespace + SELECT.
                let mut j = i + 1;
                while j < b.len() && b[j].is_ascii_whitespace() {
                    j += 1;
                }
                if prescan_starts(b, j, b"select") {
                    return true;
                }
            }
            _ => {}
        }
        i += 1;
    }
    false
}

/// Run [`rewrite_statement`] only when the prescan says the SQL text
/// may trigger a rewrite; otherwise the statement is already in its
/// final form and the rewrite is skipped (zero cost).
pub(crate) fn rewrite_statement_maybe(
    engine: &crate::Engine,
    stmt: &mut sast::Statement,
    sql: &str,
) -> Result<()> {
    if sql_may_need_rewrite(sql) {
        rewrite_statement(engine, stmt)
    } else {
        Ok(())
    }
}

/// Apply PG-ism rewrites in place. Idempotent; safe on plain engine SQL.
pub(crate) fn rewrite_statement(engine: &crate::Engine, stmt: &mut sast::Statement) -> Result<()> {
    let mut alias_map: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    collect_table_aliases_stmt(stmt, &mut alias_map);
    // Preserve the `tableoid` output name on unaliased projections before
    // the expression walker rewrites the reference into a bare OID literal.
    // PostgreSQL exposes the system column under that name, and clients such
    // as pg_dump look it up with `PQfnumber(res, "tableoid")`; a literal name
    // (e.g. `100000`) makes that lookup fail and crash the client.
    name_tableoid_projections_stmt(stmt);
    let catalog_only = statement_is_catalog_only(stmt);
    // The relation an unqualified `tableoid` resolves to (pg_dump's pg_type
    // query uses a bare `tableoid`, not `<alias>.tableoid`). Resolve it once
    // from the outermost FROM relation so the expression walker can fold it.
    // Lazy: the fold in `rewrite_expr` only fires for a bare
    // `tableoid` identifier on a catalog-only statement, so resolve the OID
    // only then. `table_oid` snapshots and sorts the whole user catalog
    // (lock + clones + hash maps) and ran on every statement — measured
    // ~4.2µs per rewrite, ~84% of the branch's extended-protocol point-
    // SELECT regression vs pristine main.
    let bare_tableoid_oid = if catalog_only && stmt_has_bare_tableoid(stmt) {
        first_from_table(stmt).map(|base| {
            if is_virtual_name(&base) {
                pg_relation_oid(&base)
                    .or_else(|| real_catalog_oid(&base))
                    .unwrap_or_else(|| virtual_oid(&base))
            } else {
                table_oid(engine, &base)
            }
        })
    } else {
        None
    };
    let top_bases = statement_top_bases(stmt);
    let tainted_ctes = tainted_cte_names(engine, stmt);
    // F8 (constraints4): rewrite `_pg_expandarray` metadata shapes
    // onto `_key_columns` joins BEFORE the degradation walk below
    // would turn them into NULLs. `expand_map` records derived
    // aliases whose exported key column carries attnums (with a
    // sibling ordinality column) for `rewrite_expr` to remap
    // `(D.K).x` / `(D.K).n` field accesses.
    let mut expand_map: ExpandMap = std::collections::HashMap::new();
    rewrite_expandarray_stmt(stmt, &mut expand_map);
    walk_statement_mut(stmt, &mut |expr: &mut sast::Expr| {
        rewrite_expr(
            engine,
            expr,
            &alias_map,
            catalog_only,
            bare_tableoid_oid,
            &tainted_ctes,
            &expand_map,
            &top_bases,
        );
        Ok(())
    })?;
    // Table-valued functions, SELECT-list SRFs, correlated-subquery
    // decorrelation and ANY/ALL subqueries (`sql::tvf`) run before the
    // legacy integer-series expansion below, which stays as a fallback
    // for shapes the newer rewrite leaves alone.
    super::super::tvf::rewrite(engine, stmt)?;
    rewrite_generate_series(stmt)?;
    rewrite_correlated(stmt);
    Ok(())
}

pub(super) fn generate_series_values_from_nums(nums: &[i64]) -> Option<sast::Query> {
    if nums.len() != 2 && nums.len() != 3 {
        return None;
    }
    let (lo, hi) = (nums[0], nums[1]);
    let step: i64 = if nums.len() == 3 { nums[2] } else { 1 };
    if step == 0 {
        return None;
    }
    // Widen before subtracting: `hi - lo` overflows i64 for extreme
    // bounds (e.g. generate_series(i64::MIN, i64::MAX)) and used to
    // panic in debug builds. The i128 span also avoids `abs()` on
    // i64::MIN. Oversized calls are left to fail in the planner.
    let span = (i128::from(hi) - i128::from(lo)).unsigned_abs();
    let step_abs = i128::from(step).unsigned_abs();
    if span / step_abs > 10_000 {
        return None;
    }
    let mut rows: Vec<String> = Vec::new();
    let mut v = lo;
    loop {
        rows.push(format!("SELECT {v}"));
        if step > 0 && v >= hi {
            break;
        }
        if step < 0 && v <= hi {
            break;
        }
        v += step;
        if rows.len() > 10_000 {
            return None;
        }
    }
    // UNION ALL of SELECTs (bare VALUES bodies are not plannable).
    // Parse in chunks and combine the chunk bodies into a balanced
    // UNION tree (review2, Finding 2): one joined string with up to
    // 10,000 `UNION ALL` legs would build a left-deep SetOperation
    // tree 10,000 deep, whose planner recursion and drop overflow
    // small stacks. UNION ALL is associative, so the balanced tree
    // is equivalent, and each chunk parse stays shallow. Chunks
    // stay small (32 legs): a chunk's UNION tree is left-deep, and
    // planner/drop recursion over the combined tree must stay far
    // inside a 2 MiB stack (task N3 frame growth pushed the old
    // 256-leg chunk depth over it).
    let dialect = sqlparser::dialect::GenericDialect {};
    let mut outer = match sqlparser::parser::Parser::parse_sql(&dialect, "SELECT 1")
        .ok()?
        .into_iter()
        .next()?
    {
        sast::Statement::Query(q) => *q,
        _ => return None,
    };
    let mut bodies: Vec<sast::SetExpr> = Vec::new();
    for chunk in rows.chunks(32) {
        let sql = chunk.join(" UNION ALL ");
        let parsed = sqlparser::parser::Parser::parse_sql(&dialect, &sql).ok()?;
        match parsed.into_iter().next()? {
            sast::Statement::Query(q) => {
                let sast::Query { body, .. } = *q;
                bodies.push(*body);
            }
            _ => return None,
        }
    }
    // Recursive-halving combine: balanced (depth log2 n) and
    // order-preserving. A FIFO-queue combine rotates the rows
    // (generate_series(1,10) came back 5..10,1..4).
    fn combine_halving(mut bodies: Vec<sast::SetExpr>) -> Option<Box<sast::SetExpr>> {
        match bodies.len() {
            0 => None,
            1 => bodies.into_iter().next().map(Box::new),
            n => {
                let right = bodies.split_off(n / 2);
                let left = combine_halving(bodies)?;
                let right = combine_halving(right)?;
                Some(Box::new(sast::SetExpr::SetOperation {
                    left,
                    right,
                    op: sast::SetOperator::Union,
                    set_quantifier: sast::SetQuantifier::All,
                }))
            }
        }
    }
    outer.body = combine_halving(bodies)?;
    Some(outer)
}

pub(super) fn generate_series_values(expr: &sast::Expr) -> Option<sast::Query> {
    let sast::Expr::Function(f) = expr else {
        return None;
    };
    if func_last_name(f) != "generate_series" {
        return None;
    }
    let nums = fn_arg_ints(&f.args)?;
    generate_series_values_from_nums(&nums)
}

/// Widen the PostgreSQL-only locking-clause strengths sqlparser
/// cannot represent (`FOR NO KEY UPDATE`, `FOR KEY SHARE`) to
/// the `FOR UPDATE` / `FOR SHARE` spellings it parses. The
/// strength distinction collapses (documented in USER-GUIDE):
/// `NO KEY UPDATE` locks as `UPDATE` and `KEY SHARE` as `SHARE`
/// — strictly stronger, never weaker, so a lock that PostgreSQL
/// would grant may block here, but never the reverse. Word
/// sequences inside strings, quoted identifiers, comments and
/// dollar-quoted literals are left untouched.
pub(crate) fn rewrite_lock_clause_strengths(sql: &str) -> String {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("no key") && !lower.contains("key share") {
        return sql.to_string();
    }
    #[derive(PartialEq)]
    enum St {
        Normal,
        Single,
        Double,
        LineComment,
        BlockComment(usize),
        Dollar(Vec<u8>),
    }
    fn dollar_tag(bytes: &[u8], start: usize) -> Option<usize> {
        let mut i = start + 1;
        if bytes.get(i) == Some(&b'$') {
            return Some(2);
        }
        if !matches!(bytes.get(i), Some(b) if b.is_ascii_alphabetic() || *b == b'_') {
            return None;
        }
        while let Some(b) = bytes.get(i) {
            if b.is_ascii_alphanumeric() || *b == b'_' {
                i += 1;
            } else {
                break;
            }
        }
        if bytes.get(i) == Some(&b'$') {
            Some(i + 1 - start)
        } else {
            None
        }
    }
    let bytes = sql.as_bytes();
    let mut words: Vec<(usize, usize, String)> = Vec::new();
    let mut state = St::Normal;
    let mut i = 0usize;
    while i < bytes.len() {
        match &state {
            St::Normal => {
                let b = bytes[i];
                if b == b'\'' {
                    state = St::Single;
                    i += 1;
                } else if b == b'"' {
                    state = St::Double;
                    i += 1;
                } else if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
                    state = St::LineComment;
                    i += 2;
                } else if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    state = St::BlockComment(1);
                    i += 2;
                } else if b == b'$' {
                    match dollar_tag(bytes, i) {
                        Some(tag_len) => {
                            state = St::Dollar(bytes[i..i + tag_len].to_vec());
                            i += tag_len;
                        }
                        None => i += 1,
                    }
                } else if b.is_ascii_alphabetic() || b == b'_' {
                    let start = i;
                    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_')
                    {
                        i += 1;
                    }
                    words.push((start, i, sql[start..i].to_ascii_lowercase()));
                } else {
                    i += 1;
                }
            }
            St::Single => {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                    } else {
                        state = St::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            St::Double => {
                if bytes[i] == b'"' {
                    if bytes.get(i + 1) == Some(&b'"') {
                        i += 2;
                    } else {
                        state = St::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            St::LineComment => {
                if bytes[i] == b'\n' {
                    state = St::Normal;
                }
                i += 1;
            }
            St::BlockComment(depth) => {
                let d = *depth;
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    state = St::BlockComment(d + 1);
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    state = if d <= 1 {
                        St::Normal
                    } else {
                        St::BlockComment(d - 1)
                    };
                    i += 2;
                } else {
                    i += 1;
                }
            }
            St::Dollar(tag) => {
                if bytes[i..].starts_with(tag.as_slice()) {
                    i += tag.len();
                    state = St::Normal;
                } else {
                    i += 1;
                }
            }
        }
    }
    // Replace non-overlapping FOR-led sequences.
    let mut replacements: Vec<(usize, usize, &'static str)> = Vec::new();
    let mut w = 0usize;
    while w < words.len() {
        if words[w].2 == "for"
            && w + 3 < words.len()
            && words[w + 1].2 == "no"
            && words[w + 2].2 == "key"
            && words[w + 3].2 == "update"
        {
            replacements.push((words[w].0, words[w + 3].1, "FOR UPDATE"));
            w += 4;
        } else if words[w].2 == "for"
            && w + 2 < words.len()
            && words[w + 1].2 == "key"
            && words[w + 2].2 == "share"
        {
            replacements.push((words[w].0, words[w + 2].1, "FOR SHARE"));
            w += 3;
        } else {
            w += 1;
        }
    }
    if replacements.is_empty() {
        return sql.to_string();
    }
    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    for (start, end, text) in replacements {
        out.push_str(&sql[cursor..start]);
        out.push_str(text);
        cursor = end;
    }
    out.push_str(&sql[cursor..]);
    out
}

/// Make a FROM-less locking clause (`SELECT 1 FOR UPDATE`, which
/// PostgreSQL accepts) parseable by sqlparser: without a FROM
/// clause sqlparser consumes the `FOR` as a bare column alias
/// and then chokes on `UPDATE`. For every `SELECT` scope that has
/// a top-level locking clause and no top-level `FROM` (including
/// scalar subqueries), insert a dummy one-row FROM source before
/// the first clause keyword (`SELECT 1 FROM (SELECT 1 AS...) AS
///... FOR UPDATE`). The dummy source contributes no locked table
/// (lock acquisition resolves real tables only) and cannot be
/// referenced by the FROM-less projection. Set operations are left
/// unchanged (locking clauses on them are rejected at plan time).
pub(crate) fn rewrite_fromless_locking_clause(sql: &str) -> String {
    #[derive(PartialEq)]
    enum St {
        Normal,
        Single,
        Double,
        LineComment,
        BlockComment(usize),
        Dollar(Vec<u8>),
    }
    fn dollar_tag(bytes: &[u8], start: usize) -> Option<usize> {
        if bytes.get(start) == Some(&b'$') {
            if !matches!(bytes.get(start + 1), Some(b) if b.is_ascii_alphabetic() || *b == b'_')
                && bytes.get(start + 1) != Some(&b'$')
            {
                return None;
            }
            let mut i = start + 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            if bytes.get(i) == Some(&b'$') {
                Some(i + 1 - start)
            } else {
                None
            }
        } else {
            None
        }
    }
    #[derive(Clone, Copy, PartialEq)]
    enum TokKind {
        Word,
        LParen,
        RParen,
        Semi,
    }
    struct Tok {
        start: usize,
        kind: TokKind,
        /// Paren nesting *inside* which this token sits (a closing
        /// paren is recorded at the outer level).
        depth: i32,
        /// Lowercase unquoted word (empty for punctuation).
        word: String,
    }
    let bytes = sql.as_bytes();
    let mut tokens: Vec<Tok> = Vec::new();
    let mut state = St::Normal;
    let mut depth: i32 = 0;
    let mut i = 0usize;
    while i < bytes.len() {
        match &state {
            St::Normal => {
                let b = bytes[i];
                if b == b'\'' {
                    state = St::Single;
                    i += 1;
                } else if b == b'"' {
                    state = St::Double;
                    i += 1;
                } else if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
                    state = St::LineComment;
                    i += 2;
                } else if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    state = St::BlockComment(1);
                    i += 2;
                } else if b == b'$' {
                    match dollar_tag(bytes, i) {
                        Some(tag_len) => {
                            state = St::Dollar(bytes[i..i + tag_len].to_vec());
                            i += tag_len;
                        }
                        None => i += 1,
                    }
                } else if b == b'(' {
                    tokens.push(Tok {
                        start: i,
                        kind: TokKind::LParen,
                        depth,
                        word: String::new(),
                    });
                    depth += 1;
                    i += 1;
                } else if b == b')' {
                    depth -= 1;
                    tokens.push(Tok {
                        start: i,
                        kind: TokKind::RParen,
                        depth,
                        word: String::new(),
                    });
                    i += 1;
                } else if b == b';' {
                    tokens.push(Tok {
                        start: i,
                        kind: TokKind::Semi,
                        depth,
                        word: String::new(),
                    });
                    i += 1;
                } else if b.is_ascii_alphabetic() || b == b'_' {
                    let start = i;
                    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_')
                    {
                        i += 1;
                    }
                    tokens.push(Tok {
                        start,
                        kind: TokKind::Word,
                        depth,
                        word: sql[start..i].to_ascii_lowercase(),
                    });
                } else {
                    i += 1;
                }
            }
            St::Single => {
                if bytes[i] == b'\'' && bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                } else {
                    if bytes[i] == b'\'' {
                        state = St::Normal;
                    }
                    i += 1;
                }
            }
            St::Double => {
                if bytes[i] == b'"' && bytes.get(i + 1) == Some(&b'"') {
                    i += 2;
                } else {
                    if bytes[i] == b'"' {
                        state = St::Normal;
                    }
                    i += 1;
                }
            }
            St::LineComment => {
                if bytes[i] == b'\n' {
                    state = St::Normal;
                }
                i += 1;
            }
            St::BlockComment(d) => {
                let d = *d;
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    state = St::BlockComment(d + 1);
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    state = if d <= 1 {
                        St::Normal
                    } else {
                        St::BlockComment(d - 1)
                    };
                    i += 2;
                } else {
                    i += 1;
                }
            }
            St::Dollar(tag) => {
                if bytes[i..].starts_with(tag.as_slice()) {
                    i += tag.len();
                    state = St::Normal;
                } else {
                    i += 1;
                }
            }
        }
    }
    let mut inserts: Vec<usize> = Vec::new();
    for sel_idx in 0..tokens.len() {
        if tokens[sel_idx].kind != TokKind::Word || tokens[sel_idx].word != "select" {
            continue;
        }
        let base = tokens[sel_idx].depth;
        // Scope ends at the enclosing `)` or at a top-level `;`.
        let end = ((sel_idx + 1)..tokens.len())
            .find(|&j| {
                tokens[j].depth < base
                    || (tokens[j].kind == TokKind::Semi && tokens[j].depth == base)
            })
            .unwrap_or(tokens.len());
        let direct: Vec<usize> = (sel_idx..end)
            .filter(|&k| tokens[k].depth == base)
            .collect();
        if direct
            .iter()
            .any(|&k| tokens[k].kind == TokKind::Word && tokens[k].word == "from")
        {
            continue;
        }
        if direct.iter().any(|&k| {
            tokens[k].kind == TokKind::Word
                && matches!(tokens[k].word.as_str(), "union" | "intersect" | "except")
        }) {
            continue;
        }
        let mut has_lock = false;
        for &k in &direct {
            if tokens[k].kind == TokKind::Word && tokens[k].word == "for" {
                if let Some(next) = tokens.get(k + 1) {
                    if next.kind == TokKind::Word
                        && next.depth == base
                        && (next.word == "update" || next.word == "share")
                    {
                        has_lock = true;
                        break;
                    }
                }
            }
        }
        if !has_lock {
            continue;
        }
        const CLAUSE_WORDS: &[&str] = &[
            "from",
            "where",
            "group",
            "having",
            "window",
            "order",
            "limit",
            "offset",
            "fetch",
            "for",
            "union",
            "intersect",
            "except",
        ];
        let Some(first_clause) = direct.iter().copied().find(|&k| {
            tokens[k].kind == TokKind::Word && CLAUSE_WORDS.contains(&tokens[k].word.as_str())
        }) else {
            continue;
        };
        let pos = tokens[first_clause].start;
        if !inserts.contains(&pos) {
            inserts.push(pos);
        }
    }
    if inserts.is_empty() {
        return sql.to_string();
    }
    inserts.sort_unstable();
    let mut out = String::with_capacity(sql.len() + inserts.len() * 64);
    let mut cursor = 0usize;
    for pos in inserts {
        out.push_str(&sql[cursor..pos]);
        out.push_str(" FROM (SELECT 1 AS _esuyo_lock_one) AS _esuyo_lock_src ");
        cursor = pos;
    }
    out.push_str(&sql[cursor..]);
    out
}

/// Rewrite `FROM pg_listening_channels()` table factors to a
/// derived table over the calling session's current channels
/// (the function is session state, so the rows must be baked at
/// parse time for this statement, like `generate_series`).
/// The SELECT-list form (`SELECT pg_listening_channels()`) is
/// set-returning in PostgreSQL, so it expands to one row per
/// channel here too (#599); see `walk_proj` below.
pub(crate) fn rewrite_listening_channels(
    engine: &crate::Engine,
    stmt: &mut sast::Statement,
) -> Result<()> {
    let channels = engine.notify_listening_current();
    let mut sql = String::new();
    if channels.is_empty() {
        sql.push_str("SELECT NULL AS pg_listening_channels WHERE false");
    } else {
        for (i, ch) in channels.iter().enumerate() {
            let esc = ch.replace('\'', "''");
            if i == 0 {
                sql.push_str(&format!("SELECT '{esc}' AS pg_listening_channels"));
            } else {
                sql.push_str(&format!(" UNION ALL SELECT '{esc}'"));
            }
        }
    }
    let Some(values_q) = parse_query_sql(&sql) else {
        return Ok(());
    };
    fn is_listening_call(expr: &sast::Expr) -> bool {
        let sast::Expr::Function(f) = expr else {
            return false;
        };
        if f.over.is_some() || func_last_name(f) != "pg_listening_channels" {
            return false;
        }
        match &f.args {
            sast::FunctionArguments::List(list) => list.args.is_empty(),
            _ => false,
        }
    }
    // PostgreSQL evaluates a set-returning function in the target
    // list once per output row set: `SELECT pg_listening_channels()`
    // yields one row per listening channel (zero rows when listening
    // to none), and combining it with a FROM clause cross-joins.
    // Lower it exactly like the FROM form: cross-join the baked
    // channels derived table and replace each call in the projection
    // with a column reference. Repeated calls read the same column,
    // which is PostgreSQL's lockstep evaluation of identical calls.
    // Grouped/HAVING selects keep the scalar first-channel stub
    // (mirroring `tvf::transform_proj_srf`'s guards) rather than
    // expanding incorrectly, and an unqualified `*` would leak the
    // derived column into the output, so those shapes are left alone.
    fn walk_proj(sel: &mut sast::Select, template: &sast::Query) -> Result<()> {
        let grouped = match &sel.group_by {
            sast::GroupByExpr::Expressions(v, _) => !v.is_empty(),
            sast::GroupByExpr::All(_) => true,
        };
        if grouped || sel.having.is_some() || !sel.lateral_views.is_empty() {
            return Ok(());
        }
        if sel
            .projection
            .iter()
            .any(|i| matches!(i, sast::SelectItem::Wildcard(_)))
        {
            return Ok(());
        }
        let mut hits = 0usize;
        for item in &sel.projection {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e)
                | sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => continue,
            };
            let _ = walk_expr_read(e, &mut |x: &sast::Expr| {
                if is_listening_call(x) {
                    hits += 1;
                }
                Ok(())
            });
        }
        if hits == 0 {
            return Ok(());
        }
        let mut existing = std::collections::HashSet::new();
        for tfj in &sel.from {
            corr_aliases_of_twj(tfj, &mut existing);
        }
        let mut alias = "__esuyo_plc".to_string();
        let mut k = 0usize;
        while existing.contains(&alias) {
            k += 1;
            alias = format!("__esuyo_plc{k}");
        }
        sel.from.push(sast::TableWithJoins {
            relation: sast::TableFactor::Derived {
                lateral: false,
                subquery: Box::new(template.clone()),
                alias: Some(sast::TableAlias {
                    explicit: false,
                    name: sast::Ident::new(alias.clone()),
                    columns: vec![sast::TableAliasColumnDef::from_name(
                        "pg_listening_channels",
                    )],
                    at: None,
                }),
                sample: None,
            },
            joins: Vec::new(),
        });
        for item in sel.projection.iter_mut() {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e)
                | sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => continue,
            };
            let _ = walk_expr_mut(e, &mut |x: &mut sast::Expr| {
                if is_listening_call(x) {
                    *x = sast::Expr::CompoundIdentifier(vec![
                        sast::Ident::new(alias.clone()),
                        sast::Ident::new("pg_listening_channels"),
                    ]);
                }
                Ok(())
            });
        }
        Ok(())
    }
    fn walk_tf(tf: &mut sast::TableFactor, template: &sast::Query) -> Result<()> {
        let hit = match tf {
            sast::TableFactor::TableFunction {
                expr: sast::Expr::Function(f),
                ..
            } => func_last_name(f) == "pg_listening_channels",
            sast::TableFactor::Function { name, .. } => {
                object_name_last_lower(name) == "pg_listening_channels"
            }
            // sqlparser 0.64 parses `FROM pg_listening_channels()`
            // as a Table factor with args (see tf_walk_tf), not
            // TableFunction — match that shape too.
            sast::TableFactor::Table { name, args, .. } => {
                args.is_some() && object_name_last_lower(name) == "pg_listening_channels"
            }
            _ => false,
        };
        if hit {
            // Replacing the factor with the baked derived table must
            // not drop a decoration (shared guard, issues #298/#300).
            super::super::table_decorations::refuse_dropped_table_decorations(tf)?;
            let alias = match tf {
                sast::TableFactor::TableFunction { alias, .. } => alias.take(),
                sast::TableFactor::Function { alias, .. } => alias.take(),
                sast::TableFactor::Table { alias, .. } => alias.take(),
                _ => None,
            };
            *tf = sast::TableFactor::Derived {
                lateral: false,
                subquery: Box::new(template.clone()),
                alias,
                sample: None,
            };
        }
        Ok(())
    }
    fn walk_twj(tfj: &mut sast::TableWithJoins, template: &sast::Query) -> Result<()> {
        walk_tf(&mut tfj.relation, template)?;
        for j in &mut tfj.joins {
            walk_tf(&mut j.relation, template)?;
        }
        Ok(())
    }
    fn walk_set(body: &mut sast::SetExpr, template: &sast::Query) -> Result<()> {
        match body {
            sast::SetExpr::Select(sel) => {
                for tfj in sel.from.iter_mut() {
                    walk_twj(tfj, template)?;
                }
                walk_proj(sel, template)
            }
            sast::SetExpr::Query(q) => walk_query(q, template),
            sast::SetExpr::SetOperation { left, right, .. } => {
                walk_set(left, template)?;
                walk_set(right, template)
            }
            _ => Ok(()),
        }
    }
    fn walk_query(q: &mut sast::Query, template: &sast::Query) -> Result<()> {
        if let Some(with) = &mut q.with {
            for cte in with.cte_tables.iter_mut() {
                walk_query(&mut cte.query, template)?;
            }
        }
        walk_set(&mut q.body, template)
    }
    match stmt {
        sast::Statement::Query(q) => walk_query(q, &values_q),
        sast::Statement::Insert(ins) => {
            if let Some(src) = &mut ins.source {
                walk_query(src, &values_q)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// PostgreSQL jsonb existence operators `?`, `?|`, `?&` cannot be
/// tokenised by sqlparser (it stops at `?`), so rewrite them outside
/// string literals/comments to `OPERATOR(pg_catalog.?)` spellings
/// sqlparser does accept (`@@@`/`@@@@` sentinels for `?|`/`?&`, which
/// sqlparser cannot tokenise even inside `OPERATOR(...)`);
/// `plan_binary` lowers those to the internal
/// `__json_exists*` functions (M7). A `?` is only rewritten in
/// operator position (preceded by a value-ending token), so bind
/// placeholders (`= ?`, `(?, ?)`) pass through untouched.
pub(crate) fn rewrite_json_existence_ops(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 16);
    let mut i = 0usize;
    let mut prev_significant: Option<u8> = None;
    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\'' => {
                // String literal ('' is an escaped quote).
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
                out.push_str(&sql[start..i]);
                prev_significant = Some(b'\'');
            }
            b'"' => {
                let start = i;
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += 1;
                }
                if i < bytes.len() {
                    i += 1;
                }
                out.push_str(&sql[start..i]);
                prev_significant = Some(b'"');
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                let start = i;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                out.push_str(&sql[start..i]);
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                let start = i;
                let mut depth = 0usize;
                while i < bytes.len() {
                    if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                        depth -= 1;
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                out.push_str(&sql[start..i]);
            }
            b'?' => {
                let prev_ok = matches!(
                    prev_significant,
                    Some(b'\'') | Some(b'"') | Some(b')') | Some(b']')
                ) || prev_significant
                    .is_some_and(|c| c.is_ascii_alphanumeric() || c == b'_');
                let two = bytes.get(i + 1).copied();
                if prev_ok && two == Some(b'|') {
                    out.push_str(" OPERATOR(pg_catalog.@@@) ");
                    i += 2;
                    prev_significant = Some(b'|');
                } else if prev_ok && two == Some(b'&') {
                    out.push_str(" OPERATOR(pg_catalog.@@@@) ");
                    i += 2;
                    prev_significant = Some(b'&');
                } else if prev_ok {
                    out.push_str(" OPERATOR(pg_catalog.?) ");
                    i += 1;
                    prev_significant = Some(b'?');
                } else {
                    out.push('?');
                    i += 1;
                    prev_significant = Some(b'?');
                }
            }
            _ => {
                let ch_len = utf8_len(b);
                out.push_str(&sql[i..i + ch_len]);
                if !b.is_ascii_whitespace() {
                    prev_significant = Some(b);
                }
                i += ch_len;
            }
        }
    }
    out
}

/// `OPERATOR(pg_catalog.<op>)` with a native comparison/regex op
/// (`=`, `<>`, `~`, …) does not tokenise in sqlparser's generic
/// dialect — the parser stops at the operator character inside the
/// wrapper (pg_dump 18 emits this spelling in its catalog queries,
/// which blocked `pg_dump` against this server even after
/// `set_config` landed, constraints4 F6). Rewrite those spellings
/// to the bare operator outside string literals/comments/quoted
/// identifiers. Non-native operators keep their `OPERATOR(...)`
/// spelling (the planner unwraps `PGCustomBinaryOperator`), and a
/// non-`pg_catalog` qualifier is left untouched.
pub(crate) fn rewrite_qualified_operators(sql: &str) -> String {
    const NATIVE_OPS: [&str; 11] = [
        "=", "<>", "!=", "<", ">", "<=", ">=", "~", "~*", "!~", "!~*",
    ];
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0usize;
    let mut prev_significant: Option<u8> = None;
    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\'' => {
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
                out.push_str(&sql[start..i]);
                prev_significant = Some(b'\'');
            }
            b'"' => {
                let start = i;
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += 1;
                }
                if i < bytes.len() {
                    i += 1;
                }
                out.push_str(&sql[start..i]);
                prev_significant = Some(b'"');
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                let start = i;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                out.push_str(&sql[start..i]);
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                let start = i;
                let mut depth = 0usize;
                while i < bytes.len() {
                    if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                        depth -= 1;
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                out.push_str(&sql[start..i]);
            }
            _ => {
                // `OPERATOR(` at a word boundary? (immediate byte,
                // so `x OPERATOR(` qualifies but `xOPERATOR(` not)
                let word_boundary =
                    i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
                if word_boundary
                    && bytes.len().saturating_sub(i) >= 9
                    && bytes[i..i + 9].eq_ignore_ascii_case(b"OPERATOR(")
                {
                    let mut j = i + 9;
                    while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                        j += 1;
                    }
                    let schema_start = j;
                    while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_')
                    {
                        j += 1;
                    }
                    let (schema, op_start) = if bytes.get(j) == Some(&b'.') {
                        (&sql[schema_start..j], j + 1)
                    } else {
                        ("", schema_start)
                    };
                    let mut k = op_start;
                    while k < bytes.len() && bytes[k] != b')' && !bytes[k].is_ascii_whitespace() {
                        k += 1;
                    }
                    let op = &sql[op_start..k];
                    while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                        k += 1;
                    }
                    if bytes.get(k) == Some(&b')')
                        && (schema.is_empty() || schema.eq_ignore_ascii_case("pg_catalog"))
                        && NATIVE_OPS.contains(&op)
                    {
                        out.push(' ');
                        out.push_str(op);
                        out.push(' ');
                        prev_significant = op.bytes().last();
                        i = k + 1;
                        continue;
                    }
                    // Not a native spelling: copy verbatim through ')'.
                    let end = if bytes.get(k) == Some(&b')') {
                        k + 1
                    } else {
                        k
                    };
                    out.push_str(&sql[i..end]);
                    prev_significant = Some(b')');
                    i = end;
                    continue;
                }
                let ch_len = utf8_len(b);
                out.push_str(&sql[i..i + ch_len]);
                if !b.is_ascii_whitespace() {
                    prev_significant = Some(b);
                }
                i += ch_len;
            }
        }
    }
    let _ = prev_significant;
    out
}

/// PostgreSQL window frame `EXCLUDE CURRENT ROW|GROUP|TIES` cannot
/// be parsed by sqlparser 0.64 (its `WindowFrame` has no exclude
/// field and the parser stops at `EXCLUDE`). Rewrite each occurrence
/// inside an `OVER (...)` spec by wrapping the window call:
/// `sum(x) OVER (... EXCLUDE TIES)` becomes
/// `__esuyo_win_exclude_ties(sum(x)) OVER (...)` with the EXCLUDE
/// clause deleted; `plan_function` unwraps the wrapper and threads
/// the exclusion into the planned frame (M4). Occurrences outside an
/// OVER spec (CREATE TABLE exclusion constraints, named-window
/// definitions) are left untouched.
pub(crate) fn rewrite_window_exclude(sql: &str) -> String {
    let mut cur = sql.to_string();
    for _ in 0..64 {
        match rewrite_one_window_exclude(&cur) {
            Some(next) => cur = next,
            None => break,
        }
    }
    cur
}

/// Paren stack for the EXCLUDE scan: `(open_pos, over_word_start,
/// def_name_range)` per nesting level.
type ExcludeParenStack = Vec<(usize, Option<usize>, Option<(usize, usize)>)>;

fn rewrite_one_window_exclude(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    // Paren stack: (open_pos, Some(over_word_start) if the '(' follows
    // OVER, Some(name_range) if the '(' follows `name AS` — a named
    // window / CTE definition paren). Matching pairs recorded as
    // (close_pos, open_pos) as they close (only pairs closed before
    // the EXCLUDE are needed).
    let mut stack: ExcludeParenStack = Vec::new();
    let mut pairs: Vec<(usize, usize)> = Vec::new();
    let mut last_word: Option<(usize, usize)> = None;
    let mut prev_word: Option<(usize, usize)> = None;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\'' => {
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
                last_word = None;
            }
            b'"' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        if bytes.get(i + 1) == Some(&b'"') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
                last_word = None;
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i = skip_ws_comments(bytes, i);
            }
            b'(' => {
                let over = last_word
                    .filter(|w| sql_word_lower(bytes, *w) == "over")
                    .map(|w| w.0);
                // `name AS (...)`: a named-window (or CTE) definition
                // paren — remembered so an EXCLUDE directly inside it
                // can be encoded into the definition name (see
                // `try_named_window_exclude_rewrite`).
                let def_name = match (prev_word, last_word) {
                    (Some(p), Some(l)) if over.is_none() && sql_word_lower(bytes, l) == "as" => {
                        Some(p)
                    }
                    _ => None,
                };
                stack.push((i, over, def_name));
                last_word = None;
                prev_word = None;
                i += 1;
            }
            b')' => {
                if let Some((open, _, _)) = stack.pop() {
                    pairs.push((i, open));
                }
                last_word = None;
                prev_word = None;
                i += 1;
            }
            _ if is_sql_word_byte(b) && !b.is_ascii_digit() => {
                let start = i;
                while i < bytes.len() && is_sql_word_byte(bytes[i]) {
                    i += 1;
                }
                let w = (start, i);
                if sql_word_lower(bytes, w) == "exclude" {
                    if let Some(next) = try_window_exclude_rewrite(sql, bytes, w, &stack, &pairs) {
                        return Some(next);
                    }
                }
                prev_word = last_word;
                last_word = Some(w);
            }
            _ => {
                if !b.is_ascii_whitespace() {
                    last_word = None;
                    prev_word = None;
                }
                i += 1;
            }
        }
    }
    None
}

fn try_window_exclude_rewrite(
    sql: &str,
    bytes: &[u8],
    exclude_word: (usize, usize),
    stack: &ExcludeParenStack,
    pairs: &[(usize, usize)],
) -> Option<String> {
    let (mode_suffix, mode_end) = {
        let w1 = read_sql_word(bytes, exclude_word.1)?;
        match sql_word_lower(bytes, w1).as_str() {
            // `EXCLUDE NO OTHERS` is the default (no exclusion):
            // simply delete the clause — no wrapper needed, in
            // inline frames and named definitions alike (F1).
            "no" => {
                let w2 = read_sql_word(bytes, w1.1)?;
                if sql_word_lower(bytes, w2) != "others" {
                    return None;
                }
                return Some(format!("{}{}", &sql[..exclude_word.0], &sql[w2.1..]));
            }
            "group" => ("_group", w1.1),
            "ties" => ("_ties", w1.1),
            "current" => {
                let w2 = read_sql_word(bytes, w1.1)?;
                if sql_word_lower(bytes, w2) != "row" {
                    return None;
                }
                ("_current_row", w2.1)
            }
            _ => return None,
        }
    };
    // Named-window definition (`WINDOW w AS (... EXCLUDE...)`):
    // the innermost `name AS (` paren is above any OVER paren (or
    // there is none). Encode the exclusion into the definition
    // name and rename references; the planner decodes the suffix
    // back into the frame (F1, round 3).
    let def_idx = stack.iter().rposition(|(_, _, d)| d.is_some());
    let over_idx = stack.iter().rposition(|(_, o, _)| o.is_some());
    if let Some(di) = def_idx {
        if over_idx.is_none_or(|oi| di > oi) {
            let name_range = stack[di].2?;
            return try_named_window_exclude_rewrite(
                sql,
                bytes,
                exclude_word,
                mode_suffix,
                mode_end,
                name_range,
            );
        }
    }
    // Innermost unmatched OVER (...) spec paren.
    let over_start = stack.iter().rev().find_map(|(_, over, _)| *over)?;
    // The token right before OVER must be the call's closing paren.
    let mut j = over_start;
    while j > 0 && bytes[j - 1].is_ascii_whitespace() {
        j -= 1;
    }
    if j == 0 || bytes[j - 1] != b')' {
        return None;
    }
    let close_pos = j - 1;
    let find_open = |close: usize| pairs.iter().find(|(c, _)| *c == close).map(|(_, o)| *o);
    let mut open_pos = find_open(close_pos)?;
    let name_start_of = |open: usize| -> usize {
        // Skip any whitespace between the name and its '(' (e.g.
        // `FILTER (WHERE...)`), then walk back over the possibly
        // schema-qualified name.
        let mut s = open;
        while s > 0 && bytes[s - 1].is_ascii_whitespace() {
            s -= 1;
        }
        while s > 0
            && (is_sql_word_byte(bytes[s - 1]) || bytes[s - 1] == b'.' || bytes[s - 1] == b'"')
        {
            s -= 1;
        }
        s
    };
    let last_component = |from: usize, to: usize| -> String {
        let text = &sql[from..to];
        text.rsplit('.')
            .next()
            .unwrap_or(text)
            .trim()
            .trim_matches('"')
            .to_ascii_lowercase()
    };
    let mut fn_start = name_start_of(open_pos);
    if last_component(fn_start, open_pos) == "filter" {
        // `count(*) FILTER (WHERE...) OVER (...)`: wrap from the
        // aggregate call whose parens precede FILTER.
        let mut k = fn_start;
        while k > 0 && bytes[k - 1].is_ascii_whitespace() {
            k -= 1;
        }
        if k == 0 || bytes[k - 1] != b')' {
            return None;
        }
        open_pos = find_open(k - 1)?;
        fn_start = name_start_of(open_pos);
    }
    if fn_start >= open_pos {
        return None;
    }
    let wrapper = format!("__esuyo_win_exclude{mode_suffix}(");
    let mut out = String::with_capacity(sql.len() + wrapper.len() + 2);
    out.push_str(&sql[..fn_start]);
    out.push_str(&wrapper);
    out.push_str(&sql[fn_start..close_pos + 1]);
    out.push(')');
    out.push_str(&sql[close_pos + 1..exclude_word.0]);
    out.push_str(&sql[mode_end..]);
    Some(out)
}

/// Named-window `EXCLUDE` rewrite (F1): `WINDOW w AS (spec EXCLUDE
/// TIES)` becomes `WINDOW w__esuyo_exclude_ties AS (spec)` with
/// every window reference to `w` renamed to the encoded name; the
/// planner strips the suffix back into `WindowExclude` when the
/// definition is resolved ([`super::plan`] decoding in
/// `resolve_window_spec`). Only unquoted identifiers are renamed;
/// a quoted window name keeps the old `42601` behaviour.
fn try_named_window_exclude_rewrite(
    sql: &str,
    bytes: &[u8],
    exclude_word: (usize, usize),
    mode_suffix: &str,
    mode_end: usize,
    name_range: (usize, usize),
) -> Option<String> {
    let name_text = &sql[name_range.0..name_range.1];
    if !name_text.bytes().all(|b| is_sql_word_byte(b) && b != b'"') || name_text.is_empty() {
        return None;
    }
    let name_lower = name_text.to_ascii_lowercase();
    let new_name = format!("{name_text}__esuyo_exclude{mode_suffix}");
    let mut edits: Vec<(usize, usize, String)> = vec![
        (name_range.0, name_range.1, new_name.clone()),
        (exclude_word.0, mode_end, String::new()),
    ];
    for r in named_window_ref_ranges(sql, bytes, &name_lower, name_range) {
        edits.push((r.0, r.1, new_name.clone()));
    }
    edits.sort_by_key(|e| e.0);
    let mut out = String::with_capacity(sql.len() + 64);
    let mut cur = 0usize;
    for (s, e, rep) in edits {
        if s < cur {
            return None;
        }
        out.push_str(&sql[cur..s]);
        out.push_str(&rep);
        cur = e;
    }
    out.push_str(&sql[cur..]);
    Some(out)
}

pub(crate) fn rewrite_generate_series(stmt: &mut sast::Statement) -> Result<()> {
    match stmt {
        sast::Statement::Query(q) => tf_walk_query(q),
        sast::Statement::Insert(ins) => {
            if let Some(src) = &mut ins.source {
                tf_walk_query(src)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn rewrite_correlated(stmt: &mut sast::Statement) {
    match stmt {
        sast::Statement::Query(q) => corr_walk_query(q),
        sast::Statement::Insert(ins) => {
            if let Some(src) = &mut ins.source {
                corr_walk_query(src);
            }
        }
        _ => {}
    }
}

fn rewrite_expr(
    engine: &crate::Engine,
    expr: &mut sast::Expr,
    alias_map: &std::collections::HashMap<String, String>,
    catalog_only: bool,
    bare_tableoid_oid: Option<i64>,
    tainted_ctes: &std::collections::HashSet<String>,
    expand_map: &ExpandMap,
    top_bases: &[String],
) {
    // Bare `tableoid` (pg_dump's pg_type query): PostgreSQL exposes the
    // system column without a qualifier when the FROM has a single base
    // relation. Fold it to that relation's real catalog OID. Only do this
    // for catalog-only statements so an ordinary user query keeps its
    // original "unknown column" error.
    if let sast::Expr::Identifier(id) = expr {
        if catalog_only && id.value.eq_ignore_ascii_case("tableoid") {
            if let Some(oid) = bare_tableoid_oid {
                // Same `tableoid(oid)` call form as the qualified
                // path below so the column keeps its name and its
                // Int (OID) wire type.
                *expr = make_one_arg_call(
                    "tableoid",
                    sast::Expr::Value(sast::Value::Number(oid.to_string(), false).into()),
                );
                return;
            }
        }
    }
    // `alias.tableoid`: PostgreSQL exposes every relation's own oid as
    // the system column `tableoid`, but our virtual catalogs have no
    // such column. When the qualifier maps to a base table, substitute
    // that table's catalog oid (describe queries compare it against
    // pg_description.classoid). The substitution is a call to the
    // internal `tableoid(oid)` scalar rather than a bare literal so
    // the output column keeps the name `tableoid` — pg_dump looks
    // columns up by name (PQfnumber) and segfaults on a miss.
    // Bare `tableoid` (pg_dump's types query selects it unqualified
    // from pg_type): substitute when the top-level FROM has a
    // single distinct base relation, mirroring the qualified form.
    // Subquery relations in the global alias map must not make
    // this look ambiguous (types query reads pg_class in a scalar
    // subquery).
    if catalog_only {
        if let sast::Expr::Identifier(id) = expr {
            if id.value.eq_ignore_ascii_case("tableoid") && top_bases.len() == 1 {
                let base = top_bases[0].clone();
                let oid = if is_virtual_name(base.as_str()) {
                    real_catalog_oid(base.as_str()).unwrap_or_else(|| virtual_oid(base.as_str()))
                } else {
                    table_oid(engine, base.as_str())
                };
                *expr = make_one_arg_call(
                    "tableoid",
                    sast::Expr::Value(sast::Value::Number(oid.to_string(), false).into()),
                );
                return;
            }
        }
    }
    if let sast::Expr::CompoundIdentifier(parts) = expr {
        if parts.len() >= 2
            && parts[parts.len() - 1]
                .value
                .eq_ignore_ascii_case("tableoid")
        {
            let qual = parts[parts.len() - 2].value.to_ascii_lowercase();
            if let Some(base) = alias_map.get(&qual) {
                let oid = if is_virtual_name(base.as_str()) {
                    // pg_dump registers catalog objects under PostgreSQL's
                    // built-in relation OIDs (e.g. NamespaceRelationId=2615)
                    // and looks them up with those same constants, so the
                    // `tableoid` column must carry the real OID, not our
                    // internal 100000+ virtual OID.
                    pg_relation_oid(base)
                        .or_else(|| real_catalog_oid(base))
                        .unwrap_or_else(|| virtual_oid(base))
                } else {
                    table_oid(engine, base)
                };
                *expr = make_one_arg_call(
                    "tableoid",
                    sast::Expr::Value(sast::Value::Number(oid.to_string(), false).into()),
                );
                return;
            }
        }
    }
    // Size functions with a literal relation argument fold to the
    // measured byte count at rewrite time (the scalar stubs in
    // `expr.rs` have no engine access and return a placeholder):
    // `pg_relation_size('<index>')` reports the index sidecar /
    // `.gidx` bytes, `pg_indexes_size('<table>')` the sum over the
    // table's indexes, table forms report partition-directory
    // bytes. Non-literal arguments keep the stub behavior.
    if let sast::Expr::Function(f) = expr {
        let fname = f
            .name
            .0
            .last()
            .map(|p| match p {
                sast::ObjectNamePart::Identifier(i) => i.value.to_ascii_lowercase(),
                _ => String::new(),
            })
            .unwrap_or_default();
        if matches!(
            fname.as_str(),
            "pg_relation_size" | "pg_table_size" | "pg_indexes_size" | "pg_total_relation_size"
        ) {
            let first_arg = match &f.args {
                sast::FunctionArguments::List(list) => list.args.first(),
                _ => None,
            };
            if let Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(arg))) = first_arg {
                if let Some(bytes) = pg_size_literal(engine, &fname, arg) {
                    *expr = sast::Expr::Value(sast::Value::Number(bytes.to_string(), false).into());
                    return;
                }
            }
        }
    }
    // Bitwise op over a NULL operand (children are rewritten first,
    // so the degraded `_pg_expandarray`/subscript NULLs from pgjdbc
    // metadata queries land here: `x[i] & 1::smallint`): strict
    // operators propagate NULL. The planner has no bitwise ops.
    // Only in metadata queries: an ordinary user query with a NULL
    // bitwise operand must keep its pre-rewrite Unsupported error.
    if catalog_only {
        let null_bitwise = match expr {
            sast::Expr::BinaryOp { op, left, right } => {
                matches!(
                    op,
                    sast::BinaryOperator::BitwiseAnd
                        | sast::BinaryOperator::BitwiseOr
                        | sast::BinaryOperator::BitwiseXor
                ) && (is_null_expr(left) || is_null_expr(right))
            }
            _ => false,
        };
        if null_bitwise {
            *expr = sast::Expr::Value(sast::Value::Null.into());
            return;
        }
    }
    // Timestamp ± interval literal (Grafana `$__timeFilter` / interval
    // arithmetic) is handled in the PLANNER, where operand types are
    // known: only TIMESTAMP ± interval (and interval + TIMESTAMP) may
    // fold the literal to nanoseconds. Folding it here, syntactically,
    // silently made `long_col + interval '1 day'` valid — a behaviour
    // change for ordinary user queries. `extract`/`date_part` over an
    // interval literal stay here (they are self-typed).
    // `extract(field FROM interval '…')` (older Grafana
    // `$__timeGroup` expands the bucket width this way).
    if let sast::Expr::Extract {
        field, expr: inner, ..
    } = expr
    {
        if let Some(ns) = interval_literal_ns(inner) {
            if let Some(replacement) = interval_extract_expr(&field.to_string(), ns, true) {
                *expr = replacement;
                return;
            }
        }
    }
    // `ARRAY(SELECT...)` (psql parses this as a function call with a
    // subquery argument): describe queries use it inside
    // `array_to_string(ARRAY(SELECT...),...)` over catalog stubs
    // (column privileges, policies, toast options, event-trigger
    // tags) whose real result is an empty array. We have no array
    // subquery evaluation, so degrade to NULL — `array_to_string`
    // and `||` both propagate NULL, which psql renders as a blank
    // cell, exactly like the empty array. User-table ARRAY subqueries
    // are likewise unsupported by the planner today.
    if let sast::Expr::Function(f) = expr {
        if func_last_name(f).eq_ignore_ascii_case("array")
            && matches!(f.args, sast::FunctionArguments::Subquery(_))
        {
            // R6-2: only degrade catalog-only subqueries. A subquery
            // over user tables must reach the planner (which either
            // privilege-checks it or refuses it) — erasing it to NULL
            // here silently bypassed the column-privilege collector.
            // R8-2: the old text-only gate also erased subqueries over
            // CTEs (`WITH q AS (SELECT b FROM t) SELECT
            // ARRAY(SELECT b FROM q)`): `q` is neither virtual nor an
            // existing table, so it slipped through. The gate is now
            // AST-based (every FROM relation of the subquery itself
            // must be virtual/catalog or absent, recursing through
            // derived tables and the subquery's own CTEs), refs to
            // tainted statement CTEs (directly or transitively over
            // user tables) disqualify, and a text scan catches user
            // tables named only inside nested expressions (EXISTS /
            // scalar subqueries in WHERE). Non-degraded subqueries
            // reach the planner and its privilege collector.
            let catalog_only = match &f.args {
                sast::FunctionArguments::Subquery(q) => {
                    query_is_catalog_only_or_no_from(q)
                        && super::super::roles::extract_from_tables(&q.to_string())
                            .iter()
                            .all(|t| {
                                let tl = t.to_ascii_lowercase();
                                !tainted_ctes.contains(&tl)
                                    && (is_virtual_name(&tl)
                                        || (!engine.table_exists(t) && !engine.view_exists(t)))
                            })
                }
                _ => false,
            };
            if catalog_only {
                *expr = sast::Expr::Value(sast::Value::Null.into());
                return;
            }
        }
    }
    // pgjdbc getTypeInfo shape:
    //  ... AND (t.typrelid = 0 OR (SELECT c.relkind = 'c'
    //        FROM pg_catalog.pg_class c WHERE c.oid = t.typrelid))
    // Correlated scalar subqueries in general are supported: the TVF
    // pass decorrelates equality-correlated scalar/EXISTS/IN/ANY/ALL
    // subqueries (mixed comparisons via per-key summaries), and shapes
    // outside that set are refused with 0A000. This pg_class shape is
    // the exception that remains: it would correlate against the
    // virtual catalog, which has no pg_class rows to join. Every row
    // of our virtual pg_type has typrelid = 0 (base types only, no
    // composites), so the subquery arm is never the deciding one; answer
    // `false` and let the `typrelid = 0` arm carry the predicate.
    if let sast::Expr::Subquery(q) = expr {
        let text = q.to_string().to_ascii_lowercase();
        if text.contains("relkind") && text.contains("typrelid") && text.contains("pg_class") {
            // pgjdbc selects a boolean comparison (`relkind = 'c'`), while
            // pg_dump's pg_type query selects the bare `relkind` column
            // (text) inside a CASE. Preserve each shape's result type so
            // the enclosing CASE/coalesce branches still unify.
            let compact: String = text.chars().filter(|c| !c.is_whitespace()).collect();
            let is_bool_cmp = compact.contains("relkind=")
                || compact.contains("=relkind")
                || compact.contains("relkind<>")
                || compact.contains("relkind!=");
            if is_bool_cmp {
                *expr = sast::Expr::Value(sast::Value::Boolean(false).into());
            } else {
                // Every virtual pg_type row has typrelid = 0, so the CASE
                // ELSE arm is never reached; a text placeholder keeps the
                // branches type-compatible without a correlated subquery.
                *expr = sast::Expr::Value(sast::Value::SingleQuotedString(" ".to_string()).into());
            }
            return;
        }
    }
    // pg_dump's pg_attribute query uses correlated scalar subqueries over
    // `unnest(a.attoptions)` (the attoptions/attversion columns). Our
    // virtual catalog carries no per-attribute options, so the correct
    // result is NULL; degrade instead of failing to plan a correlated
    // table function the executor cannot evaluate.
    if let sast::Expr::Subquery(q) = expr {
        if catalog_only && query_from_has_unnest(q) {
            *expr = sast::Expr::Value(sast::Value::Null.into());
            return;
        }
    }
    // `(pg_catalog.current_schemas(true))[1]` and friends: our search path
    // is just "$user", public, so any element resolves to 'public' for the
    // identity comparisons pgjdbc/psql make.
    // F8 pre-computation (owned replacement; borrows end before the
    // handler below assigns through `expr`).
    let ea_repl: Option<sast::Expr> = if expand_map.is_empty() {
        None
    } else {
        expand_derived_ref(expr, expand_map)
    };
    if let sast::Expr::CompoundFieldAccess { root, access_chain } = expr {
        // Children are rewritten first, so `current_schemas(...)` may
        // already have become ARRAY['pg_catalog','public'] by now.
        fn is_cs_expr(e: &sast::Expr) -> bool {
            match e {
                sast::Expr::Function(f) => func_last_name(f) == "current_schemas",
                sast::Expr::Nested(inner) => is_cs_expr(inner),
                sast::Expr::Array(arr) => {
                    let texts: Vec<String> = arr
                        .elem
                        .iter()
                        .filter_map(|x| match x {
                            sast::Expr::Value(v) => v.value.clone().into_string(),
                            _ => None,
                        })
                        .collect();
                    texts.len() == 2 && texts[0] == "pg_catalog" && texts[1] == "public"
                }
                _ => false,
            }
        }
        let is_cs = is_cs_expr(root);
        if is_cs {
            *expr = sast::Expr::Value(sast::Value::SingleQuotedString("public".to_string()).into());
            return;
        }
        // F8: `(D.K).x` / `(D.K).n` over a derived select whose bare
        // `_pg_expandarray(...) AS K` item was rewritten onto real
        // `_key_columns` columns by the statement pre-pass — remap
        // to the exported attnum / ordinality columns instead of
        // degrading to NULL below.
        if let Some(repl) = ea_repl {
            *expr = repl;
            return;
        }
        // An `_pg_expandarray(...)` composite is expanded into real key rows
        // by the TVF layer (`tvf::transform_expandarray_srf`). Leave its
        // `.x`/`.n` field accesses intact so that rewrite can see them.
        let mut has_expandarray = false;
        let _ = walk_expr_read(root, &mut |x: &sast::Expr| {
            if let sast::Expr::Function(f) = x {
                if func_last_name(f) == "_pg_expandarray" {
                    has_expandarray = true;
                }
            }
            Ok(())
        });
        if has_expandarray {
            return;
        }
        // pgjdbc metadata queries subscript / field-access catalog
        // array columns (`con.confkey[pos.n]`,
        // `(information_schema._pg_expandarray(i.indkey)).n`,
        // `(result.KEYS).x`). The virtual `pg_index`/`pg_constraint`
        // catalogs are empty stubs, so NULL is the correct value for
        // every such row (there are none) — degrade instead of failing
        // with unsupported-expression. A literal array-text subscript
        // with a literal index still resolves to its element.
        // Qualified key-vector subscript `c.conkey[1]`: sqlparser
        // gives root=`c`, chain=[Dot(conkey), Index(1)] (len 2),
        // which the len>1 degradation below would NULL. Normalize
        // to root=CompoundIdentifier([c, conkey]), chain=[Index]
        // so the len-1 exemption (and the planner) treat it like
        // the bare form (any index expression, evaluated by the
        // planner's __array_subscript lowering).
        if catalog_only && access_chain.len() == 2 {
            let normalized = match (&access_chain[0], &access_chain[1]) {
                (
                    sast::AccessExpr::Dot(field),
                    sast::AccessExpr::Subscript(sast::Subscript::Index { index: _ }),
                ) => {
                    let col = dot_field_name(field).to_ascii_lowercase();
                    // `i_indoption` is pgjdbc's derived-table alias
                    // for pg_index.indoption (`tmp.I_INDOPTION[i]`);
                    // column-valued indices execute too (the planner
                    // owns the __array_subscript lowering).
                    if matches!(
                        col.as_str(),
                        "conkey"
                            | "indkey"
                            | "indoption"
                            | "i_indoption"
                            | "indclass"
                            | "indcollation"
                    ) {
                        let mut parts: Vec<sast::Ident> = match &**root {
                            sast::Expr::Identifier(id) => vec![id.clone()],
                            sast::Expr::CompoundIdentifier(ids) => ids.clone(),
                            _ => Vec::new(),
                        };
                        if !parts.is_empty() {
                            parts.push(sast::Ident::new(col));
                            Some(sast::Expr::CompoundFieldAccess {
                                root: Box::new(sast::Expr::CompoundIdentifier(parts)),
                                access_chain: vec![access_chain[1].clone()],
                            })
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                }
                _ => None,
            };
            if let Some(n) = normalized {
                *expr = n;
                return;
            }
        }
        let null_expr = || sast::Expr::Value(sast::Value::Null.into());
        let replacement: Option<sast::Expr> = if !catalog_only {
            None // ordinary query: keep the original Unsupported error
        } else if access_chain.len() == 1 {
            match &access_chain[0] {
                sast::AccessExpr::Subscript(sast::Subscript::Index { index }) => {
                    let root_ref: &sast::Expr = root;
                    let idx_ref: &sast::Expr = index;
                    // pg_dump's `typname[0] = '_'` uses PostgreSQL's 0-based
                    // subscript on the `name` type, yielding the first
                    // character as text. `__array_elem` is 1-based and typed
                    // Long, which would wrongly coerce `'_'` to bigint.
                    let is_typname = matches!(
                        root_ref,
                        sast::Expr::Identifier(id) if id.value.eq_ignore_ascii_case("typname")
                    );
                    let root_col = match root_ref {
                        sast::Expr::CompoundIdentifier(parts) => {
                            parts.last().map(|p| p.value.to_ascii_lowercase())
                        }
                        sast::Expr::Identifier(id) => Some(id.value.to_ascii_lowercase()),
                        _ => None,
                    };
                    // Catalog key-vector subscripts (`conkey[1]` in
                    // psql \d+, `indoption[i]` in pgjdbc) execute for
                    // real via the planner's `__array_subscript`
                    // lowering — leave them untouched
                    // Other subscripts still degrade below.
                    if matches!(
                        root_col.as_deref(),
                        Some(
                            "conkey"
                                | "indkey"
                                | "indoption"
                                | "i_indoption"
                                | "indclass"
                                | "indcollation"
                        )
                    ) {
                        None
                    } else if is_typname && literal_int(idx_ref) == Some(0) {
                        Some(make_call(
                            "substring",
                            vec![
                                root_ref.clone(),
                                sast::Expr::Value(
                                    sast::Value::Number("1".to_string(), false).into(),
                                ),
                                sast::Expr::Value(
                                    sast::Value::Number("1".to_string(), false).into(),
                                ),
                            ],
                        ))
                    } else {
                        let elem = match (literal_array_elems(root_ref), literal_int(idx_ref)) {
                            (Some(elems), Some(pos)) if pos >= 1 => elems
                                .get((pos - 1) as usize)
                                .cloned()
                                .unwrap_or_else(null_expr),
                            // Non-literal subscript of a catalog array/vector
                            // column (e.g. `indkey[pos]`): resolve the element at
                            // runtime instead of collapsing to NULL.
                            _ => make_call("__array_elem", vec![root_ref.clone(), idx_ref.clone()]),
                        };
                        Some(elem)
                    }
                }
                sast::AccessExpr::Dot(field) => {
                    let fname = dot_field_name(field);
                    if fname.eq_ignore_ascii_case("x")
                        || fname.eq_ignore_ascii_case("n")
                        || is_null_expr(root)
                    {
                        Some(null_expr())
                    } else {
                        None
                    }
                }
                sast::AccessExpr::Subscript(sast::Subscript::Slice { .. }) => Some(null_expr()),
            }
        } else if !access_chain.is_empty() {
            let has_subscript = access_chain
                .iter()
                .any(|a| matches!(a, sast::AccessExpr::Subscript(_)));
            let last_is_xy = match access_chain.last() {
                Some(sast::AccessExpr::Dot(field)) => {
                    let fname = dot_field_name(field);
                    fname.eq_ignore_ascii_case("x") || fname.eq_ignore_ascii_case("n")
                }
                _ => false,
            };
            if has_subscript || last_is_xy || is_null_expr(root) {
                Some(null_expr())
            } else {
                None
            }
        } else {
            None
        };
        if let Some(replacement) = replacement {
            *expr = replacement;
            return;
        }
    }
    // Bare `current_schemas(...)` (e.g. `= ANY(current_schemas(true))`):
    // a two-element literal array; the ANY rewrite below turns it into IN.
    if let sast::Expr::Function(f) = expr {
        let name = func_last_name(f);
        // `_pg_expandarray(<catalog key vector>)` is a set-returning
        // function expanded by the TVF layer into `(x, n)` rows over
        // `_key_columns`. Do not degrade it here: pgjdbc's getPrimaryKeys
        // and getIndexInfo rely on `.n` for KEY_SEQ / ORDINAL_POSITION.
        if name == "_pg_expandarray" {
            return;
        }
        // `date_part('epoch', interval '…')` (function form of the
        // Extract rewrite above; older Grafana macro expansions).
        if name == "date_part" {
            if let sast::FunctionArguments::List(list) = &f.args {
                let arg_exprs: Vec<&sast::Expr> = list
                    .args
                    .iter()
                    .filter_map(|a| match a {
                        sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => Some(e),
                        _ => None,
                    })
                    .collect();
                if arg_exprs.len() == 2 {
                    if let Some(field) = literal_string(arg_exprs[0]) {
                        if let Some(ns) = interval_literal_ns(arg_exprs[1]) {
                            if let Some(replacement) = interval_extract_expr(&field, ns, false) {
                                *expr = replacement;
                                return;
                            }
                        }
                    }
                }
            }
        }
        if name == "current_schemas" {
            *expr = sast::Expr::Array(sast::Array {
                elem: vec![
                    sast::Expr::Value(
                        sast::Value::SingleQuotedString("pg_catalog".to_string()).into(),
                    ),
                    sast::Expr::Value(sast::Value::SingleQuotedString("public".to_string()).into()),
                ],
                named: true,
            });
            return;
        }
        if name == "array_upper" {
            if let Some(n) = fn_first_array_arg(f) {
                *expr = sast::Expr::Value(sast::Value::Number(n.to_string(), false).into());
                return;
            }
        }
    }
    // COLLATE pg_catalog.default (and any collation) is ignored.
    if let sast::Expr::Collate { expr: inner, .. } = expr {
        let taken = (**inner).clone();
        *expr = taken;
        return;
    }
    // `'name'::regclass` -> oid literal; other ::oid/::name casts keep
    // planner handling (Long/Text).
    if let sast::Expr::Cast {
        expr: inner,
        data_type,
        ..
    } = expr
    {
        let printed = data_type.to_string().to_ascii_uppercase();
        let head_full = printed.split('(').next().unwrap_or("").trim();
        // Schema-qualified casts (`::pg_catalog.regclass`) resolve by
        // their final component.
        let head = head_full.rsplit('.').next().unwrap_or(head_full).trim();
        // `'pg_catalog.array_in'::regproc`: pgjdbc compares catalog
        // function-oid columns (all 0 in our virtual catalogs) against
        // regproc literals. No function has a real oid here, so a
        // never-equal sentinel (-1) preserves the comparison outcome.
        if head == "REGPROC" {
            if let sast::Expr::Value(v) = inner.as_ref() {
                if let Some(text) = v.value.clone().into_string() {
                    // Known builtin input/output names resolve to their
                    // real PG OIDs, bare or
                    // schema-qualified, so catalog comparisons such as
                    // `typinput = 'boolin'::regproc` and
                    // `typinput = 'pg_catalog.array_in'::regproc` hold.
                    if let Some(oid) = pg_regproc_oid(&text) {
                        *expr =
                            sast::Expr::Value(sast::Value::Number(oid.to_string(), false).into());
                        return;
                    }
                    if text.contains('.') {
                        // Schema-qualified builtin names (pgjdbc
                        // catalog comparisons): keep the never-equal
                        // sentinel so comparisons against our all-zero
                        // function-oid columns stay false.
                        *expr = sast::Expr::UnaryOp {
                            op: sast::UnaryOperator::Minus,
                            expr: Box::new(sast::Expr::Value(
                                sast::Value::Number("1".to_string(), false).into(),
                            )),
                        };
                    } else {
                        // Bare unknown function name (psql `\sf nosuch`
                        // sends `'nosuch'::regproc::oid`): no function
                        // exists in the empty pg_proc, so error exactly
                        // like PG's regproc input function. Routing
                        // through pg_get_functiondef keeps the -1
                        // sentinel from wrapping to 4294967295 in psql.
                        *expr = make_one_arg_call(
                            "pg_get_functiondef",
                            sast::Expr::Value(sast::Value::SingleQuotedString(text).into()),
                        );
                    }
                    return;
                }
            }
        }
        if head == "REGCLASS" {
            if let sast::Expr::Value(v) = inner.as_ref() {
                if let Some(text) = v.value.clone().into_string() {
                    // Strip any schema qualifier / quotes inside.
                    let name = text.rsplit('.').next().unwrap_or(&text).trim_matches('"');
                    // Numeric input is the OID itself (psql \d+
                    // sends `'<oid>'::regclass` after fetching the
                    // oid); name input resolves via the catalog.
                    let oid = match name.parse::<i64>() {
                        Ok(n) if n >= 0 => n,
                        _ => table_oid(engine, name),
                    };
                    *expr = sast::Expr::Value(sast::Value::Number(oid.to_string(), false).into());
                    return;
                }
            }
        }
        // `(<expr>::regtype)::text` / `::varchar`: PostgreSQL renders a
        // regtype OID as format_type(oid, -1). Clients such as
        // pgjdbc compare `t.typname` against `format_type(...)`, which is
        // emitted as this nested cast shape.
        if matches!(head, "TEXT" | "VARCHAR" | "BPCHAR") {
            // The inner cast may be wrapped in Nested by the parser
            // (`('int4'::regtype)::text`).
            let mut inner_probe: &sast::Expr = inner.as_ref();
            while let sast::Expr::Nested(x) = inner_probe {
                inner_probe = x;
            }
            if let sast::Expr::Cast {
                expr: inner2,
                data_type: dt2,
                ..
            } = inner_probe
            {
                let printed2 = dt2.to_string().to_ascii_uppercase();
                let head_full2 = printed2.split('(').next().unwrap_or("").trim();
                let head2 = head_full2.rsplit('.').next().unwrap_or(head_full2).trim();
                if head2 == "REGTYPE" {
                    let mut oid_expr: &sast::Expr = inner2.as_ref();
                    while let sast::Expr::Nested(x) = oid_expr {
                        oid_expr = x;
                    }
                    let oid_expr = match oid_expr {
                        // `'int4'::regtype` is resolved through to_regtype.
                        sast::Expr::Value(v) => match v.value.clone().into_string() {
                            Some(name) => match super::super::expr::type_name_to_oid(&name) {
                                Some(oid) => sast::Expr::Value(
                                    sast::Value::Number(oid.to_string(), false).into(),
                                ),
                                None => sast::Expr::Value(sast::Value::Null.into()),
                            },
                            None => oid_expr.clone(),
                        },
                        other => other.clone(),
                    };
                    *expr = make_call(
                        "format_type",
                        vec![
                            oid_expr,
                            sast::Expr::Value(sast::Value::Number("-1".to_string(), false).into()),
                        ],
                    );
                    return;
                }
            }
        }
    }
    // `x = ANY(ARRAY[...])` / `x = ANY('{..}'::text[])` -> IN list.
    // Other comparison operators fold to an OR chain, which carries
    // PostgreSQL's three-valued ANY semantics (TRUE if any comparison
    // is true, else NULL if any is NULL, else FALSE; empty -> FALSE).
    if let sast::Expr::AnyOp {
        left,
        compare_op,
        right,
        ..
    } = expr
    {
        if matches!(compare_op, sast::BinaryOperator::Eq) {
            if let Some(elems) = any_array_elems(right) {
                let taken_left = (**left).clone();
                *expr = sast::Expr::In {
                    expr: Box::new(taken_left),
                    target: sast::InTarget::List(elems),
                    negated: false,
                    global: false,
                };
                return;
            }
        } else if let Some(elems) = any_array_elems(right) {
            let taken_left = (**left).clone();
            let cmp = compare_op.clone();
            *expr = fold_any_all_literal(taken_left, cmp, elems, false);
            return;
        }
    }
    // `x <> ALL(ARRAY[...])` / `x <> ALL('{..}'::text[])` -> NOT IN
    // (pgjdbc `getSQLKeywords` filters the keyword stub this way).
    // Other operators fold to an AND chain (FALSE if any comparison
    // is false, else NULL if any is NULL, else TRUE; empty -> TRUE).
    if let sast::Expr::AllOp {
        left,
        compare_op,
        right,
    } = expr
    {
        if matches!(compare_op, sast::BinaryOperator::NotEq) {
            if let Some(elems) = any_array_elems(right) {
                let taken_left = (**left).clone();
                *expr = sast::Expr::In {
                    expr: Box::new(taken_left),
                    target: sast::InTarget::List(elems),
                    negated: true,
                    global: false,
                };
                return;
            }
        } else if let Some(elems) = any_array_elems(right) {
            let taken_left = (**left).clone();
            let cmp = compare_op.clone();
            *expr = fold_any_all_literal(taken_left, cmp, elems, true);
            return;
        }
    }
    // current_user / session_user / user / current_schema keywords.
    if let sast::Expr::Identifier(ident) = expr {
        if ident.quote_style.is_none() {
            let lower = ident.value.to_ascii_lowercase();
            let fname = match lower.as_str() {
                "current_user" => Some("current_user"),
                "current_role" => Some("current_role"),
                "session_user" | "user" => Some("session_user"),
                "current_schema" => Some("current_schema"),
                "current_catalog" => Some("current_database"),
                _ => None,
            };
            if let Some(fname) = fname {
                *expr = make_zero_arg_call(fname);
            }
        }
    }
}

/// True when the statement mentions `esuyo_wait_for_seq` as a function
/// or identifier (or inside a string literal), mirroring the old
/// rendered-SQL substring check in `execute_parsed` without rendering
/// the statement (Finding 8: `Display` recurses over deep trees).
pub(crate) fn stmt_mentions_wait_for_seq(stmt: &sast::Statement) -> bool {
    let mut found = false;
    let _ = walk_statement(stmt, &mut |e: &sast::Expr| {
        if !found {
            found = match e {
                sast::Expr::Function(f) => f.name.0.iter().any(|part| match part {
                    sast::ObjectNamePart::Identifier(id) => {
                        id.value.to_ascii_lowercase().contains("esuyo_wait_for_seq")
                    }
                    _ => false,
                }),
                sast::Expr::Identifier(id) => {
                    id.value.to_ascii_lowercase().contains("esuyo_wait_for_seq")
                }
                sast::Expr::CompoundIdentifier(parts) => parts
                    .iter()
                    .any(|p| p.value.to_ascii_lowercase().contains("esuyo_wait_for_seq")),
                sast::Expr::Value(v) => v
                    .value
                    .to_string()
                    .to_ascii_lowercase()
                    .contains("esuyo_wait_for_seq"),
                _ => false,
            };
        }
        Ok(())
    });
    found
}
