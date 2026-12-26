use super::*;

pub(super) struct AsofScan {
    /// Byte position to insert MATCH_CONDITION at.
    pub(super) insert_at: usize,
    /// Condition text (inside of ON parens, or the raw ON expression).
    pub(super) cond: String,
    /// Span of the ON clause to delete (tokens ON..end), if any.
    pub(super) on_span: Option<(usize, usize)>,
    /// Span of the TOLERANCE clause to delete (tokens), if any.
    pub(super) tol_span: Option<(usize, usize)>,
    pub(super) tolerance_ns: Option<i64>,
    pub(super) native: bool,
    /// Bare-column key list from `ON (col[, col ...])` (issue #259),
    /// when the ON group was exactly that shape.
    pub(super) bare_cols: Vec<String>,
}

/// If tokens `[from, to)` are exactly a bare column list
/// `col[, col ...]` (single identifiers only — no qualifiers,
/// operators or literals), return the normalized column names.
/// `TRUE`/`FALSE` are excluded so a boolean-constant ON keeps its
/// ordinary meaning.
fn bare_col_list(input: &str, toks: &[Tok], from: usize, to: usize) -> Option<Vec<String>> {
    if from >= to || to > toks.len() {
        return None;
    }
    let mut cols = Vec::new();
    let mut expect_ident = true;
    for t in &toks[from..to] {
        if expect_ident {
            match t.kind {
                TokKind::Word => {
                    let raw = tok_text(input, t);
                    if raw.eq_ignore_ascii_case("TRUE") || raw.eq_ignore_ascii_case("FALSE") {
                        return None;
                    }
                    cols.push(raw.to_ascii_lowercase());
                }
                TokKind::QIdent => cols.push(ident_name(input, t)?),
                _ => return None,
            }
            expect_ident = false;
        } else if t.kind == TokKind::Sym(b',') {
            expect_ident = true;
        } else {
            return None;
        }
    }
    if expect_ident {
        return None;
    }
    Some(cols)
}

/// Analyze the tokens after an `ASOF JOIN`/`LT JOIN` (starting just
/// after the JOIN keyword) without consuming them.
pub(super) fn scan_asof(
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
    let mut bare_cols: Vec<String> = Vec::new();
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
                    "USING" | "NATURAL" => {
                        return Err(Error::Unsupported(
                            "ASOF JOIN / LT JOIN / SPLICE JOIN do not support \
                             USING/NATURAL (use ON (<left key> = <right key>, ...))"
                                .to_string(),
                        ));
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
                                // Bare-column form `ON (col[, col ...])`
                                // (issue #259): carried to the planner,
                                // which expands each name to the
                                // same-named left/right equality. The
                                // MATCH_CONDITION placeholder is TRUE.
                                if let Some(cols) = bare_col_list(input, toks, j + 1, close_idx) {
                                    bare_cols = cols;
                                    cond = Some("TRUE".to_string());
                                } else {
                                    cond = Some(if inner.is_empty() {
                                        "TRUE".to_string()
                                    } else {
                                        bare_in_wrapped(&inner)
                                    });
                                }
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
                                                        | "ASOF"
                                                        | "LT"
                                                        | "SPLICE"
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
                                // Paren-less bare form `ON col` carries
                                // the same meaning as `ON (col)` (#259).
                                if let Some(cols) = bare_col_list(input, toks, j, k) {
                                    bare_cols = cols;
                                    cond = Some("TRUE".to_string());
                                } else {
                                    cond = Some(if text.is_empty() {
                                        "TRUE".to_string()
                                    } else {
                                        bare_in_wrapped(&text)
                                    });
                                }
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
                    | "CROSS" | "ASOF" | "LT" | "SPLICE" => break,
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
        bare_cols,
    })
}

/// One `RANGE BETWEEN` bound, before position (start/end) checks.
#[derive(Debug, Clone, Copy, PartialEq)]
enum RangeBound {
    Offset(i64),
    UnboundedPreceding,
    UnboundedFollowing,
}

/// Parse one range bound starting at token `j`: `UNBOUNDED PRECEDING`,
/// `UNBOUNDED FOLLOWING`, `CURRENT ROW`, or `<interval> PRECEDING` /
/// `<interval> FOLLOWING`. Returns the bound and the next token index.
fn parse_range_bound(
    input: &str,
    toks: &[Tok],
    j: usize,
) -> std::result::Result<(RangeBound, usize), Error> {
    let bad = || {
        Error::Parse(
            "WINDOW JOIN RANGE bound must be <interval> PRECEDING, <interval> FOLLOWING, \
             CURRENT ROW, UNBOUNDED PRECEDING or UNBOUNDED FOLLOWING"
                .to_string(),
        )
    };
    if is_word(input, toks.get(j), "UNBOUNDED") {
        if is_word(input, toks.get(j + 1), "PRECEDING") {
            return Ok((RangeBound::UnboundedPreceding, j + 2));
        }
        if is_word(input, toks.get(j + 1), "FOLLOWING") {
            return Ok((RangeBound::UnboundedFollowing, j + 2));
        }
        return Err(bad());
    }
    if is_word(input, toks.get(j), "CURRENT") && is_word(input, toks.get(j + 1), "ROW") {
        return Ok((RangeBound::Offset(0), j + 2));
    }
    // `<interval> PRECEDING|FOLLOWING` (also possibly negative-signed:
    // reject the sign with the generic message).
    if is_sym(toks.get(j), b'-') || is_sym(toks.get(j), b'+') {
        return Err(bad());
    }
    let (ns, next) = parse_interval(input, toks, j).map_err(|_| bad())?;
    if is_word(input, toks.get(next), "PRECEDING") {
        return Ok((RangeBound::Offset(-ns), next + 1));
    }
    if is_word(input, toks.get(next), "FOLLOWING") {
        return Ok((RangeBound::Offset(ns), next + 1));
    }
    Err(bad())
}

pub(super) struct WindowScan {
    pub(super) insert_at: usize,
    pub(super) cond: String,
    pub(super) on_span: Option<(usize, usize)>,
    /// TIME / RANGE / mode-word token spans to delete.
    pub(super) delete_spans: Vec<(usize, usize)>,
    pub(super) spec: WindowJoinSpec,
    pub(super) native: bool,
}

/// Analyze the tokens after a `WINDOW JOIN` (starting just after the
/// JOIN keyword) without consuming them. Grammar (design
/// the window-join design notes §2): relation `[AS] alias`, then in any order
/// before the statement boundary: `[WJ|WJ1]`, `ON (<keys>)` or a bare
/// ON expression, `TIME (<l>, <r>)`, `RANGE BETWEEN <b> AND <b>`, and a
/// trailing mode word.
pub(super) fn scan_window_join(
    input: &str,
    toks: &[Tok],
    join_kw_idx: usize,
) -> std::result::Result<WindowScan, Error> {
    let rel_end = relation_end(input, toks, join_kw_idx + 1);
    let insert_at = toks
        .get(rel_end.saturating_sub(1))
        .map(|t| t.end)
        .unwrap_or_else(|| input.len());
    let mut j = rel_end;
    let mut depth = 0i32;
    let mut on_span: Option<(usize, usize)> = None;
    let mut delete_spans: Vec<(usize, usize)> = Vec::new();
    let mut cond: Option<String> = None;
    let mut native = false;
    let mut prevailing: Option<bool> = None;
    let mut lo: Option<Option<i64>> = None;
    let mut hi: Option<Option<i64>> = None;
    let mut left_time_text: Option<String> = None;
    let mut right_time_text: Option<String> = None;
    let range_err = || {
        Error::Parse(
            "WINDOW JOIN requires RANGE BETWEEN <bound> AND <bound> \
             (e.g. RANGE BETWEEN 30s PRECEDING AND 30s FOLLOWING)"
                .to_string(),
        )
    };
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
                    // Mode words (before ON or after RANGE).
                    "WJ" | "PREVAILING" => {
                        if prevailing.replace(true).is_some() {
                            return Err(Error::Parse(
                                "WINDOW JOIN has more than one mode word (WJ / WJ1)".to_string(),
                            ));
                        }
                        delete_spans.push((j, j + 1));
                        j += 1;
                        continue;
                    }
                    "WJ1" => {
                        if prevailing.replace(false).is_some() {
                            return Err(Error::Parse(
                                "WINDOW JOIN has more than one mode word (WJ / WJ1)".to_string(),
                            ));
                        }
                        delete_spans.push((j, j + 1));
                        j += 1;
                        continue;
                    }
                    "MATCH_CONDITION" if on_span.is_none() && is_sym(toks.get(j + 1), b'(') => {
                        let group_end = skip_balanced(toks, j + 1);
                        let open = toks[j + 1];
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
                            bare_in_wrapped(&inner)
                        });
                        native = true;
                        on_span = Some((j, group_end));
                        j = group_end;
                        continue;
                    }
                    "ON" if on_span.is_none() => {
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
                                bare_in_wrapped(&inner)
                            });
                            on_span = Some((on_start, group_end));
                            j = group_end;
                            continue;
                        }
                        // Bare ON expression until a boundary.
                        let expr_start = toks.get(j).map(|x| x.start).unwrap_or(input.len());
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
                                            "RANGE"
                                                | "TIME"
                                                | "WJ"
                                                | "WJ1"
                                                | "PREVAILING"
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
                            bare_in_wrapped(&text)
                        });
                        on_span = Some((on_start, k));
                        j = k;
                        continue;
                    }
                    "TIME" if left_time_text.is_none() => {
                        if !is_sym(toks.get(j + 1), b'(') {
                            return Err(Error::Parse(
                                "WINDOW JOIN TIME must be TIME (<left time expr>, <right time expr>)"
                                    .to_string(),
                            ));
                        }
                        let time_start = j;
                        let group_end = skip_balanced(toks, j + 1);
                        // Split the parenthesised group at its single
                        // top-level comma.
                        let mut commas: Vec<usize> = Vec::new();
                        let mut d = 0i32;
                        for (k, tok) in toks
                            .iter()
                            .enumerate()
                            .take(group_end.saturating_sub(1))
                            .skip(j + 2)
                        {
                            match tok.kind {
                                TokKind::Sym(b'(') => d += 1,
                                TokKind::Sym(b')') => d -= 1,
                                TokKind::Sym(b',') if d == 0 => commas.push(k),
                                _ => {}
                            }
                        }
                        if commas.len() != 1 {
                            return Err(Error::Parse(
                                "WINDOW JOIN TIME must be TIME (<left time expr>, <right time expr>)"
                                    .to_string(),
                            ));
                        }
                        let comma = commas[0];
                        let text_of = |from: usize, to: usize| -> String {
                            let s = toks.get(from).map(|x| x.start).unwrap_or(input.len());
                            let e = toks
                                .get(to.saturating_sub(1))
                                .map(|x| x.end)
                                .unwrap_or(input.len());
                            input.get(s..e).unwrap_or("").trim().to_string()
                        };
                        let ltext = text_of(j + 2, comma);
                        let rtext = text_of(comma + 1, group_end.saturating_sub(1));
                        if ltext.is_empty() || rtext.is_empty() {
                            return Err(Error::Parse(
                                "WINDOW JOIN TIME must be TIME (<left time expr>, <right time expr>)"
                                    .to_string(),
                            ));
                        }
                        left_time_text = Some(ltext);
                        right_time_text = Some(rtext);
                        delete_spans.push((time_start, group_end));
                        j = group_end;
                        continue;
                    }
                    "RANGE" => {
                        if lo.is_some() {
                            return Err(Error::Parse(
                                "WINDOW JOIN has more than one RANGE clause".to_string(),
                            ));
                        }
                        if !is_word(input, toks.get(j + 1), "BETWEEN") {
                            return Err(range_err());
                        }
                        let range_start = j;
                        let (start_bound, next1) = parse_range_bound(input, toks, j + 2)?;
                        if !is_word(input, toks.get(next1), "AND") {
                            return Err(range_err());
                        }
                        let (end_bound, next2) = parse_range_bound(input, toks, next1 + 1)?;
                        lo = Some(match start_bound {
                            RangeBound::Offset(v) => Some(v),
                            RangeBound::UnboundedPreceding => None,
                            RangeBound::UnboundedFollowing => {
                                return Err(Error::Parse(
                                    "WINDOW JOIN RANGE cannot start with UNBOUNDED FOLLOWING"
                                        .to_string(),
                                ))
                            }
                        });
                        hi = Some(match end_bound {
                            RangeBound::Offset(v) => Some(v),
                            RangeBound::UnboundedFollowing => None,
                            RangeBound::UnboundedPreceding => {
                                return Err(Error::Parse(
                                    "WINDOW JOIN RANGE cannot end with UNBOUNDED PRECEDING"
                                        .to_string(),
                                ))
                            }
                        });
                        if let (Some(l), Some(h)) = (lo.unwrap_or(None), hi.unwrap_or(None)) {
                            if l > h {
                                return Err(Error::Parse(
                                    "WINDOW JOIN RANGE start is after its end \
                                     (start offset must be <= end offset)"
                                        .to_string(),
                                ));
                            }
                        }
                        delete_spans.push((range_start, next2));
                        j = next2;
                        continue;
                    }
                    "WHERE" | "GROUP" | "ORDER" | "LIMIT" | "HAVING" | "WINDOW" | "UNION"
                    | "EXCEPT" | "INTERSECT" | "JOIN" | "INNER" | "LEFT" | "RIGHT" | "FULL"
                    | "CROSS" | "ASOF" | "SPLICE" => break,
                    _ => {}
                }
            }
            _ => {}
        }
        j += 1;
    }
    let (Some(lo), Some(hi)) = (lo, hi) else {
        return Err(range_err());
    };
    Ok(WindowScan {
        insert_at,
        cond: cond.unwrap_or_else(|| "TRUE".to_string()),
        on_span: if native { None } else { on_span },
        delete_spans,
        spec: WindowJoinSpec {
            lo_offset_ns: lo,
            hi_offset_ns: hi,
            prevailing: prevailing.unwrap_or(true),
            left_time_text,
            right_time_text,
        },
        native,
    })
}
