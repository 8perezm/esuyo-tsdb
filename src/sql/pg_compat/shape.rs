use super::*;

// ---------------------------------------------------------------------------
// Token-level pre-parse shape bound (review2, Finding 2).
//
// `validate_expr_depth` above runs on the AST, but sqlparser builds
// the whole tree first: a 100k-term flat `x = 1 AND x = 1 AND...`
// chain parses into a deep left-spined tree whose recursive
// drop/clone/Display aborts the process before validation can run.
// The scanner below walks the SQL *text* with an explicit heap stack
// (never the call stack), simulates the AST depth the tokens would
// produce (frame stack for parens/brackets/CASE, a shunting-yard per
// frame for operator precedence, segment resets on commas/clause
// keywords so sibling lists - VALUES rows, IN lists, projections -
// count by their deepest element, not their length), and rejects
// with the same raw-depth error as soon as the simulated depth would
// exceed `MAX_EXPR_RAW_DEPTH`. It runs before `Parser::parse_sql`,
// so an over-deep tree never exists. String literals, quoted
// identifiers, dollar-quoted strings and comments are single tokens
// and never contribute operators or parens.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ShapeTokKind {
    Word,
    /// String literal, quoted identifier, number, `$n` placeholder,
    /// or dollar-quoted string: an operand with no inner structure.
    Atom,
    Sym,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct ShapeTok<'a> {
    pub(super) kind: ShapeTokKind,
    pub(super) text: &'a str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ShapeFrameKind {
    Root,
    Paren,
    /// Cast type parameters, e.g. the `(10)` in `varchar(10)`: the
    /// result is discarded (the cast itself already counted).
    TypeParen,
    Bracket,
    Case,
}

#[derive(Debug, Clone, Copy)]
struct ShapeOp {
    prec: u8,
    /// `Some(stage)` for BETWEEN: 0 awaits the separating AND,
    /// 1 awaits the upper bound.
    between: Option<u8>,
}

struct ShapeFrame {
    pub(super) kind: ShapeFrameKind,
    /// Depth of the popped base operand for call parens / subscripts
    /// (the function name or the subscripted value), if any.
    base: Option<usize>,
    /// Depths of operands awaiting reduction in this segment.
    pub(super) values: Vec<usize>,
    values_max: usize,
    ops: Vec<ShapeOp>,
    /// Pending prefix operators (`NOT`, unary `-`,...) awaiting the
    /// next operand; each adds one depth level to it.
    prefix: usize,
    /// Deepest completed segment in this frame (comma/clause
    /// siblings take the max, never the sum).
    accum: usize,
    expect_operand: bool,
    /// Previous token was `.` in a qualified name: the next token is
    /// part of the same identifier, not a new operand.
    continuation: bool,
    after_select: bool,
    expect_by: bool,
    join_head: bool,
    set_quantifier: bool,
    /// Accumulated left depth for UNION/EXCEPT/INTERSECT chains in
    /// this frame (left-deep, like the AST).
    set_result: Option<usize>,
}

impl ShapeFrame {
    pub(super) fn new(kind: ShapeFrameKind, base: Option<usize>) -> Self {
        ShapeFrame {
            kind,
            base,
            values: Vec::new(),
            values_max: 0,
            ops: Vec::new(),
            prefix: 0,
            accum: 0,
            expect_operand: true,
            continuation: false,
            after_select: false,
            expect_by: false,
            join_head: false,
            set_quantifier: false,
            set_result: None,
        }
    }
}

fn shape_depth_err() -> Error {
    Error::StackDepthExceeded(format!(
        "expression nesting exceeds the maximum raw depth of {MAX_EXPR_RAW_DEPTH}"
    ))
}

fn shape_recalc(f: &mut ShapeFrame) {
    f.values_max = f.values.iter().copied().max().unwrap_or(0);
}

fn shape_push_value(f: &mut ShapeFrame, depth: usize) -> Result<()> {
    if depth > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    f.values.push(depth);
    f.values_max = f.values_max.max(depth);
    // Pending operators will each wrap the deepest operand.
    if f.values_max + f.ops.len() > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    f.expect_operand = false;
    f.continuation = false;
    f.after_select = false;
    f.expect_by = false;
    f.set_quantifier = false;
    f.join_head = false;
    Ok(())
}

fn shape_apply_postfix(f: &mut ShapeFrame) -> Result<()> {
    if let Some(v) = f.values.last_mut() {
        *v += 1;
        let nv = *v;
        if nv > MAX_EXPR_RAW_DEPTH {
            return Err(shape_depth_err());
        }
        f.values_max = f.values_max.max(nv);
    } else {
        shape_push_value(f, 2)?;
    }
    f.expect_operand = false;
    Ok(())
}

fn shape_reduce_top(f: &mut ShapeFrame) -> Result<()> {
    let Some(op) = f.ops.pop() else {
        return Ok(());
    };
    let result = if op.between == Some(1) {
        let hi = f.values.pop().unwrap_or(1);
        let lo = f.values.pop().unwrap_or(1);
        let left = f.values.pop().unwrap_or(1);
        hi.max(lo).max(left) + 1
    } else {
        let right = f.values.pop().unwrap_or(1);
        let left = f.values.pop().unwrap_or(1);
        right.max(left) + 1
    };
    if result > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    f.values.push(result);
    shape_recalc(f);
    if f.values_max + f.ops.len() > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    Ok(())
}

/// Finish the current comma/clause segment: reduce its operators and
/// fold the result into the frame's running sibling maximum.
fn shape_finalize_segment(f: &mut ShapeFrame) -> Result<()> {
    while !f.ops.is_empty() {
        shape_reduce_top(f)?;
    }
    if f.values_max > f.accum {
        f.accum = f.values_max;
    }
    f.values.clear();
    f.ops.clear();
    f.values_max = 0;
    f.prefix = 0;
    f.expect_operand = true;
    f.continuation = false;
    f.after_select = false;
    f.expect_by = false;
    f.join_head = false;
    f.set_quantifier = false;
    Ok(())
}

fn shape_push_binary(f: &mut ShapeFrame, prec: u8, between: Option<u8>) -> Result<()> {
    if f.values_max.max(1) + f.ops.len() + 1 > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    f.ops.push(ShapeOp { prec, between });
    f.expect_operand = true;
    f.prefix = 0;
    f.continuation = false;
    f.after_select = false;
    f.expect_by = false;
    f.set_quantifier = false;
    f.join_head = false;
    Ok(())
}

fn shape_binary(f: &mut ShapeFrame, prec: u8, between: Option<u8>) -> Result<()> {
    while let Some(top) = f.ops.last() {
        if top.prec >= prec {
            shape_reduce_top(f)?;
        } else {
            break;
        }
    }
    shape_push_binary(f, prec, between)
}

fn shape_and(f: &mut ShapeFrame) -> Result<()> {
    // The AND separating a BETWEEN's bounds is not a logical AND.
    while let Some(top) = f.ops.last().copied() {
        if top.between == Some(0) {
            f.ops.last_mut().expect("shape op").between = Some(1);
            f.expect_operand = true;
            f.prefix = 0;
            return Ok(());
        }
        if top.prec >= 3 {
            shape_reduce_top(f)?;
        } else {
            break;
        }
    }
    shape_push_binary(f, 3, None)
}

/// Depth of a closing frame: deepest segment, plus one level for a
/// pending set-operation combination when present.
fn shape_finish(f: &mut ShapeFrame) -> Result<usize> {
    shape_finalize_segment(f)?;
    let mut result = f.accum.max(1);
    if let Some(left) = f.set_result {
        let combined = left.max(f.accum).max(1) + 1;
        if combined > MAX_EXPR_RAW_DEPTH {
            return Err(shape_depth_err());
        }
        result = result.max(combined);
    }
    if result > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    Ok(result)
}

fn shape_push_frame(
    frames: &mut Vec<ShapeFrame>,
    kind: ShapeFrameKind,
    base: Option<usize>,
) -> Result<()> {
    if frames.len() > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    frames.push(ShapeFrame::new(kind, base));
    Ok(())
}

fn shape_close_frame(
    frames: &mut Vec<ShapeFrame>,
    kinds: &[ShapeFrameKind],
    extra_level: bool,
) -> Result<()> {
    let Some(top) = frames.last() else {
        return Ok(());
    };
    if !kinds.contains(&top.kind) {
        return Ok(()); // unmatched closer: the parser reports it
    }
    let mut frame = frames.pop().expect("shape frame");
    let is_type = frame.kind == ShapeFrameKind::TypeParen;
    let base = frame.base;
    let inner = shape_finish(&mut frame)?;
    if is_type {
        return Ok(()); // type parameters were already counted by `::`
    }
    let mut result = inner.max(base.unwrap_or(0));
    if extra_level {
        result += 1;
    }
    if result > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    let Some(outer) = frames.last_mut() else {
        return Ok(());
    };
    result = result.saturating_add(outer.prefix);
    if result > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    outer.prefix = 0;
    shape_push_value(outer, result)
}

fn shape_set_op(frames: &mut [ShapeFrame]) -> Result<()> {
    let f = frames.last_mut().expect("shape frame");
    shape_finalize_segment(f)?;
    let core = f.accum.max(1);
    let combined = match f.set_result {
        Some(prev) => {
            let c = prev.max(core) + 1;
            if c > MAX_SET_LEGS {
                return Err(Error::StackDepthExceeded(format!(
                    "expression nesting exceeds the maximum raw depth \
                     ({MAX_SET_LEGS} UNION/EXCEPT/INTERSECT legs)"
                )));
            }
            c
        }
        None => core,
    };
    f.set_result = Some(combined);
    f.accum = 0;
    f.expect_operand = true;
    f.prefix = 0;
    f.set_quantifier = true;
    f.after_select = false;
    f.expect_by = false;
    f.join_head = false;
    Ok(())
}

fn shape_prefix_op(frames: &mut [ShapeFrame]) -> Result<()> {
    let f = frames.last_mut().expect("shape frame");
    f.prefix += 1;
    if f.prefix > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    Ok(())
}

fn shape_is(text: &str, kw: &str) -> bool {
    text.eq_ignore_ascii_case(kw)
}

fn shape_word_at<'a>(toks: &[ShapeTok<'a>], pos: usize, off: usize) -> Option<&'a str> {
    match toks.get(pos + off) {
        Some(t) if t.kind == ShapeTokKind::Word => Some(t.text),
        _ => None,
    }
}

fn shape_sym_at<'a>(toks: &[ShapeTok<'a>], pos: usize, off: usize) -> Option<&'a str> {
    match toks.get(pos + off) {
        Some(t) if t.kind == ShapeTokKind::Sym => Some(t.text),
        _ => None,
    }
}

/// Consume a (possibly qualified) name after COLLATE.
fn shape_consume_name(toks: &[ShapeTok<'_>], pos: &mut usize) {
    match toks.get(*pos) {
        Some(t) if t.kind != ShapeTokKind::Sym => *pos += 1,
        _ => return,
    }
    while shape_sym_at(toks, *pos, 0) == Some(".")
        && matches!(toks.get(*pos + 1), Some(t) if t.kind != ShapeTokKind::Sym)
    {
        *pos += 2;
    }
}

/// Consume the type after `::` (already counted as one postfix level
/// by the caller). Parenthesised type parameters push a TypeParen
/// frame for the main loop; each `[...]` array dimension adds one
/// more postfix level, matching the nested `DataType::Array` depth.
fn shape_consume_cast_type(
    toks: &[ShapeTok<'_>],
    pos: &mut usize,
    frames: &mut Vec<ShapeFrame>,
) -> Result<()> {
    if shape_word_at(toks, *pos, 0).is_some_and(|w| shape_is(w, "setof")) {
        *pos += 1;
    }
    match toks.get(*pos) {
        Some(t) if t.kind != ShapeTokKind::Sym => *pos += 1,
        _ => return Ok(()),
    }
    while shape_sym_at(toks, *pos, 0) == Some(".")
        && matches!(toks.get(*pos + 1), Some(t) if t.kind != ShapeTokKind::Sym)
    {
        *pos += 2;
    }
    while let Some(w) = shape_word_at(toks, *pos, 0) {
        if shape_is(w, "precision") || shape_is(w, "varying") {
            *pos += 1;
        } else if shape_is(w, "with") || shape_is(w, "without") {
            *pos += 1;
            if shape_word_at(toks, *pos, 0).is_some_and(|x| shape_is(x, "time")) {
                *pos += 1;
            }
            if shape_word_at(toks, *pos, 0).is_some_and(|x| shape_is(x, "zone")) {
                *pos += 1;
            }
        } else {
            break;
        }
    }
    if shape_sym_at(toks, *pos, 0) == Some("(") {
        *pos += 1;
        return shape_push_frame(frames, ShapeFrameKind::TypeParen, None);
    }
    while shape_sym_at(toks, *pos, 0) == Some("[") {
        let mut depth = 0usize;
        while *pos < toks.len() {
            let t = toks[*pos];
            *pos += 1;
            match t.text {
                "[" => depth += 1,
                "]" => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        break;
                    }
                }
                _ => {}
            }
        }
        let f = frames.last_mut().expect("shape frame");
        shape_apply_postfix(f)?;
    }
    Ok(())
}

/// Handle the tokens after `IS` in operator position: `IS [NOT]
/// DISTINCT FROM x` is a comparison; `IS [NOT] NULL|TRUE|...` is a
/// postfix test on the current operand.
fn shape_is_operator(
    toks: &[ShapeTok<'_>],
    pos: &mut usize,
    frames: &mut [ShapeFrame],
) -> Result<()> {
    let w0 = shape_word_at(toks, *pos, 0);
    let w1 = shape_word_at(toks, *pos, 1);
    let w2 = shape_word_at(toks, *pos, 2);
    let is_word = |w: Option<&str>, kw: &str| w.is_some_and(|x| shape_is(x, kw));
    if (is_word(w0, "distinct") && is_word(w1, "from"))
        || (is_word(w0, "not") && is_word(w1, "distinct") && is_word(w2, "from"))
    {
        *pos += if is_word(w0, "not") { 3 } else { 2 };
        let f = frames.last_mut().expect("shape frame");
        return shape_binary(f, 4, None);
    }
    let postfix = |w: Option<&str>| {
        ["null", "true", "false", "unknown", "document"]
            .iter()
            .any(|kw| is_word(w, kw))
    };
    if postfix(w0) {
        *pos += 1;
    } else if is_word(w0, "not") && postfix(w1) {
        *pos += 2;
    } else {
        return Ok(()); // unrecognised: leave the text to the parser
    }
    let f = frames.last_mut().expect("shape frame");
    shape_apply_postfix(f)
}

fn shape_word(
    text: &str,
    toks: &[ShapeTok<'_>],
    pos: &mut usize,
    frames: &mut Vec<ShapeFrame>,
) -> Result<()> {
    {
        let f = frames.last_mut().expect("shape frame");
        if f.continuation {
            f.continuation = false;
            f.expect_operand = false;
            return Ok(());
        }
    }
    let expect_operand = frames.last().expect("shape frame").expect_operand;
    let top_kind = frames.last().expect("shape frame").kind;
    if shape_is(text, "case") && expect_operand {
        return shape_push_frame(frames, ShapeFrameKind::Case, None);
    }
    if shape_is(text, "end") && top_kind == ShapeFrameKind::Case {
        return shape_close_frame(frames, &[ShapeFrameKind::Case], true);
    }
    if !expect_operand {
        if shape_is(text, "is") {
            return shape_is_operator(toks, pos, frames);
        }
        if shape_is(text, "collate") {
            {
                let f = frames.last_mut().expect("shape frame");
                shape_apply_postfix(f)?;
            }
            shape_consume_name(toks, pos);
            return Ok(());
        }
        if shape_is(text, "at")
            && shape_word_at(toks, *pos, 0).is_some_and(|w| shape_is(w, "time"))
            && shape_word_at(toks, *pos, 1).is_some_and(|w| shape_is(w, "zone"))
        {
            *pos += 2;
            let f = frames.last_mut().expect("shape frame");
            return shape_binary(f, 5, None);
        }
        if shape_is(text, "and") {
            let f = frames.last_mut().expect("shape frame");
            return shape_and(f);
        }
        if shape_is(text, "or") {
            let f = frames.last_mut().expect("shape frame");
            return shape_binary(f, 2, None);
        }
        if shape_is(text, "union") || shape_is(text, "except") || shape_is(text, "intersect") {
            return shape_set_op(frames);
        }
        if shape_is(text, "between") {
            let f = frames.last_mut().expect("shape frame");
            return shape_binary(f, 4, Some(0));
        }
        if shape_is(text, "in") || shape_is(text, "like") || shape_is(text, "ilike") {
            let f = frames.last_mut().expect("shape frame");
            return shape_binary(f, 4, None);
        }
        if shape_is(text, "similar") {
            if shape_word_at(toks, *pos, 0).is_some_and(|w| shape_is(w, "to")) {
                *pos += 1;
            }
            let f = frames.last_mut().expect("shape frame");
            return shape_binary(f, 4, None);
        }
        if shape_is(text, "not") {
            // `NOT IN/LIKE/BETWEEN...` (next token handled as the
            // operator) or a `NOT NULL` constraint: either way the
            // NOT itself does not nest an operand here.
            return Ok(());
        }
    }
    if shape_is(text, "not") && expect_operand {
        return shape_prefix_op(frames);
    }
    if shape_is(text, "exists") && expect_operand {
        return shape_prefix_op(frames);
    }
    if (shape_is(text, "distinct") || shape_is(text, "all"))
        && (frames.last().expect("shape frame").after_select
            || frames.last().expect("shape frame").set_quantifier)
    {
        let f = frames.last_mut().expect("shape frame");
        f.after_select = false;
        f.set_quantifier = false;
        return Ok(());
    }
    if !expect_operand
        && (shape_is(text, "left")
            || shape_is(text, "right")
            || shape_is(text, "full")
            || shape_is(text, "inner")
            || shape_is(text, "outer")
            || shape_is(text, "cross")
            || shape_is(text, "natural"))
    {
        let f = frames.last_mut().expect("shape frame");
        shape_finalize_segment(f)?;
        f.join_head = true;
        return Ok(());
    }
    if shape_is(text, "join") && (!expect_operand || frames.last().expect("shape frame").join_head)
    {
        let f = frames.last_mut().expect("shape frame");
        return shape_finalize_segment(f);
    }
    if shape_is(text, "by") && frames.last().expect("shape frame").expect_by {
        frames.last_mut().expect("shape frame").expect_by = false;
        return Ok(());
    }
    if (shape_is(text, "when") || shape_is(text, "then") || shape_is(text, "else"))
        && top_kind == ShapeFrameKind::Case
    {
        let f = frames.last_mut().expect("shape frame");
        return shape_finalize_segment(f);
    }
    if shape_is(text, "select") {
        let f = frames.last_mut().expect("shape frame");
        shape_finalize_segment(f)?;
        f.after_select = true;
        return Ok(());
    }
    if shape_is(text, "partition") {
        let f = frames.last_mut().expect("shape frame");
        shape_finalize_segment(f)?;
        f.expect_by = true;
        return Ok(());
    }
    if shape_is(text, "from") {
        let f = frames.last_mut().expect("shape frame");
        return shape_finalize_segment(f);
    }
    if !expect_operand
        && (shape_is(text, "where")
            || shape_is(text, "group")
            || shape_is(text, "having")
            || shape_is(text, "order")
            || shape_is(text, "limit")
            || shape_is(text, "offset")
            || shape_is(text, "fetch")
            || shape_is(text, "window")
            || shape_is(text, "returning")
            || shape_is(text, "values")
            || shape_is(text, "into")
            || shape_is(text, "set")
            || shape_is(text, "using")
            || shape_is(text, "for")
            || shape_is(text, "on")
            || shape_is(text, "as")
            || shape_is(text, "escape"))
    {
        let by = shape_is(text, "group") || shape_is(text, "order");
        let f = frames.last_mut().expect("shape frame");
        shape_finalize_segment(f)?;
        if by {
            f.expect_by = true;
        }
        return Ok(());
    }
    // Ordinary identifier/literal keyword operand.
    let f = frames.last_mut().expect("shape frame");
    let depth = 1 + f.prefix;
    f.prefix = 0;
    shape_push_value(f, depth)
}

fn shape_symbol(
    text: &str,
    toks: &[ShapeTok<'_>],
    pos: &mut usize,
    frames: &mut Vec<ShapeFrame>,
) -> Result<()> {
    if text == "*" && frames.last().is_some_and(|f| f.continuation) {
        let f = frames.last_mut().expect("shape frame");
        f.continuation = false;
        f.expect_operand = false;
        return Ok(());
    }
    let expect_operand = frames.last().expect("shape frame").expect_operand;
    match text {
        "(" => {
            let base = {
                let f = frames.last_mut().expect("shape frame");
                if !f.expect_operand && !f.values.is_empty() {
                    let b = f.values.pop();
                    shape_recalc(f);
                    b
                } else {
                    None
                }
            };
            shape_push_frame(frames, ShapeFrameKind::Paren, base)
        }
        ")" => shape_close_frame(
            frames,
            &[ShapeFrameKind::Paren, ShapeFrameKind::TypeParen],
            true,
        ),
        "[" => {
            let base = {
                let f = frames.last_mut().expect("shape frame");
                if !f.expect_operand && !f.values.is_empty() {
                    let b = f.values.pop();
                    shape_recalc(f);
                    b
                } else {
                    None
                }
            };
            shape_push_frame(frames, ShapeFrameKind::Bracket, base)
        }
        "]" => shape_close_frame(frames, &[ShapeFrameKind::Bracket], true),
        "," => {
            let f = frames.last_mut().expect("shape frame");
            shape_finalize_segment(f)
        }
        ";" => {
            if frames.len() == 1 {
                let f = &mut frames[0];
                shape_finish(f)?;
                f.set_result = None;
                f.accum = 0;
                f.values.clear();
                f.ops.clear();
                f.values_max = 0;
                f.prefix = 0;
                f.expect_operand = true;
                f.continuation = false;
                f.after_select = false;
                f.expect_by = false;
                f.join_head = false;
                f.set_quantifier = false;
                Ok(())
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_finalize_segment(f)
            }
        }
        "." => {
            let f = frames.last_mut().expect("shape frame");
            if !f.expect_operand && !f.values.is_empty() {
                f.expect_operand = true;
                f.continuation = true;
            }
            Ok(())
        }
        "::" => {
            if !expect_operand {
                {
                    let f = frames.last_mut().expect("shape frame");
                    shape_apply_postfix(f)?;
                }
                shape_consume_cast_type(toks, pos, frames)?;
                frames.last_mut().expect("shape frame").expect_operand = false;
            }
            Ok(())
        }
        "!" => {
            if expect_operand {
                shape_prefix_op(frames)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_apply_postfix(f)
            }
        }
        "||" => {
            if expect_operand {
                let f = frames.last_mut().expect("shape frame");
                let depth = 1 + f.prefix;
                f.prefix = 0;
                shape_push_value(f, depth)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 6, None)
            }
        }
        "?" => {
            if expect_operand {
                let f = frames.last_mut().expect("shape frame");
                let depth = 1 + f.prefix;
                f.prefix = 0;
                shape_push_value(f, depth)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 5, None)
            }
        }
        "*" => {
            if expect_operand {
                let f = frames.last_mut().expect("shape frame");
                let depth = 1 + f.prefix;
                f.prefix = 0;
                shape_push_value(f, depth)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 8, None)
            }
        }
        "+" | "-" => {
            if expect_operand {
                shape_prefix_op(frames)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 7, None)
            }
        }
        "~" | "@" | "|/" | "||/" => {
            if expect_operand {
                shape_prefix_op(frames)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 5, None)
            }
        }
        "=" | "<" | ">" | "<=" | ">=" | "<>" | "!=" => {
            if expect_operand {
                let f = frames.last_mut().expect("shape frame");
                let depth = 1 + f.prefix;
                f.prefix = 0;
                shape_push_value(f, depth)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 4, None)
            }
        }
        "/" | "%" => {
            if expect_operand {
                let f = frames.last_mut().expect("shape frame");
                let depth = 1 + f.prefix;
                f.prefix = 0;
                shape_push_value(f, depth)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 8, None)
            }
        }
        "^" => {
            if expect_operand {
                let f = frames.last_mut().expect("shape frame");
                let depth = 1 + f.prefix;
                f.prefix = 0;
                shape_push_value(f, depth)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 9, None)
            }
        }
        ":" => {
            if frames.last().expect("shape frame").kind == ShapeFrameKind::Bracket {
                let f = frames.last_mut().expect("shape frame");
                shape_finalize_segment(f)
            } else {
                Ok(())
            }
        }
        _ => {
            if expect_operand {
                let f = frames.last_mut().expect("shape frame");
                let depth = 1 + f.prefix;
                f.prefix = 0;
                shape_push_value(f, depth)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 5, None)
            }
        }
    }
}

fn shape_is_word_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

fn shape_is_word_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

/// Scan a plain `'...'` string starting at the opening quote;
/// returns the index just past the closing quote (or EOF).
fn shape_scan_plain_string(bytes: &[u8], mut i: usize) -> usize {
    i += 1;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            if bytes.get(i + 1) == Some(&b'\'') {
                i += 2;
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    i
}

/// Scan an `E'...'` string starting at the opening quote; backslash
/// escapes the next byte.
fn shape_scan_escape_string(bytes: &[u8], mut i: usize) -> usize {
    i += 1;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i = (i + 2).min(bytes.len()),
            b'\'' => {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            _ => i += 1,
        }
    }
    i
}

fn shape_tokens(sql: &str) -> Vec<ShapeTok<'_>> {
    const MULTI_OPS: &[&str] = &[
        "!~*", "->>", "#>>", "||/", "->", "#>", "@>", "<@", "@@", "!~", "~*", "||", "::", ":=",
        "<=", ">=", "<>", "!=", "<<", ">>", "|/", "?|", "?&", "=>", "**",
    ];
    let bytes = sql.as_bytes();
    let mut toks: Vec<ShapeTok<'_>> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let c = bytes[i];
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if c == b'-' && bytes.get(i + 1) == Some(&b'-') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if c == b'/' && bytes.get(i + 1) == Some(&b'*') {
            // PostgreSQL block comments nest.
            i += 2;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if c == b'\'' {
            let start = i;
            i = shape_scan_plain_string(bytes, i);
            toks.push(ShapeTok {
                kind: ShapeTokKind::Atom,
                text: &sql[start..i],
            });
            continue;
        }
        if c == b'"' || c == b'`' {
            let quote = c;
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
            toks.push(ShapeTok {
                kind: ShapeTokKind::Atom,
                text: &sql[start..i],
            });
            continue;
        }
        if c == b'$' {
            // Dollar-quoted string `$tag$...$tag$` (tag must not
            // start with a digit, so `$1` placeholders stay atoms),
            // a `$n` placeholder, or a lone `$` symbol.
            let mut j = i + 1;
            while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
                j += 1;
            }
            let tag_ok = j == i + 1 || !bytes[i + 1].is_ascii_digit();
            if tag_ok && j < bytes.len() && bytes[j] == b'$' {
                let delim = &sql[i..=j];
                let (start, end) = match sql[j + 1..].find(delim) {
                    Some(rel) => (i, j + 1 + rel + delim.len()),
                    None => (i, bytes.len()),
                };
                toks.push(ShapeTok {
                    kind: ShapeTokKind::Atom,
                    text: &sql[start..end],
                });
                i = end;
                continue;
            }
            if j > i + 1 && bytes[i + 1].is_ascii_digit() {
                let mut k = i + 1;
                while k < bytes.len() && bytes[k].is_ascii_digit() {
                    k += 1;
                }
                toks.push(ShapeTok {
                    kind: ShapeTokKind::Atom,
                    text: &sql[i..k],
                });
                i = k;
                continue;
            }
            toks.push(ShapeTok {
                kind: ShapeTokKind::Sym,
                text: "$",
            });
            i += 1;
            continue;
        }
        if shape_is_word_start(c) {
            let start = i;
            while i < bytes.len() && shape_is_word_char(bytes[i]) {
                i += 1;
            }
            let word = &sql[start..i];
            let first = word.as_bytes()[0];
            if word.eq_ignore_ascii_case("u")
                && bytes.get(i) == Some(&b'&')
                && bytes.get(i + 1) == Some(&b'\'')
            {
                i += 1;
                i = shape_scan_plain_string(bytes, i);
                toks.push(ShapeTok {
                    kind: ShapeTokKind::Atom,
                    text: &sql[start..i],
                });
                continue;
            }
            if word.len() == 1 && matches!(first, b'e' | b'E') && bytes.get(i) == Some(&b'\'') {
                i = shape_scan_escape_string(bytes, i);
                toks.push(ShapeTok {
                    kind: ShapeTokKind::Atom,
                    text: &sql[start..i],
                });
                continue;
            }
            if word.len() == 1
                && matches!(first, b'b' | b'B' | b'x' | b'X')
                && bytes.get(i) == Some(&b'\'')
            {
                i = shape_scan_plain_string(bytes, i);
                toks.push(ShapeTok {
                    kind: ShapeTokKind::Atom,
                    text: &sql[start..i],
                });
                continue;
            }
            toks.push(ShapeTok {
                kind: ShapeTokKind::Word,
                text: word,
            });
            continue;
        }
        if c.is_ascii_digit() || (c == b'.' && bytes.get(i + 1).is_some_and(|n| n.is_ascii_digit()))
        {
            let start = i;
            while i < bytes.len() {
                let ch = bytes[i];
                let exponent_sign = (ch == b'+' || ch == b'-')
                    && i > start
                    && matches!(bytes[i - 1], b'e' | b'E')
                    && bytes.get(i + 1).is_some_and(|n| n.is_ascii_digit());
                if ch.is_ascii_alphanumeric() || ch == b'_' || ch == b'.' || exponent_sign {
                    i += 1;
                } else {
                    break;
                }
            }
            toks.push(ShapeTok {
                kind: ShapeTokKind::Atom,
                text: &sql[start..i],
            });
            continue;
        }
        let rest = &sql[i..];
        if let Some(op) = MULTI_OPS.iter().find(|op| rest.starts_with(**op)) {
            toks.push(ShapeTok {
                kind: ShapeTokKind::Sym,
                text: op,
            });
            i += op.len();
            continue;
        }
        let ch_len = rest.chars().next().map(|ch| ch.len_utf8()).unwrap_or(1);
        toks.push(ShapeTok {
            kind: ShapeTokKind::Sym,
            text: &rest[..ch_len],
        });
        i += ch_len;
    }
    toks
}

/// Reject SQL text whose simulated AST depth would exceed
/// `MAX_EXPR_RAW_DEPTH`, before any recursive AST is built from it
/// (review2, Finding 2). Runs on the raw text and again on the
/// pre-parsed text in `Engine::parse_one`.
pub(crate) fn validate_sql_text_shape(sql: &str) -> Result<()> {
    validate_sql_text_shape_estimate(sql)?;
    Ok(())
}

/// [`validate_sql_text_shape`] plus the round-4 estimated
/// parser-AST bytes for the statement's `VALUES` lists (0 when
/// there are none). `Engine::parse_one` uses it to refuse, before
/// building the AST, a statement whose AST alone would exceed the
/// query memory limit.
pub(crate) fn validate_sql_text_shape_estimate(sql: &str) -> Result<u64> {
    let toks = shape_tokens(sql);
    let estimate = check_values_row_cap(&toks)?;
    let mut frames = vec![ShapeFrame::new(ShapeFrameKind::Root, None)];
    let mut pos = 0usize;
    while pos < toks.len() {
        let tok = toks[pos];
        pos += 1;
        match tok.kind {
            ShapeTokKind::Atom => {
                let f = frames.last_mut().expect("shape frame");
                if f.continuation {
                    f.continuation = false;
                    f.expect_operand = false;
                } else {
                    let depth = 1 + f.prefix;
                    f.prefix = 0;
                    shape_push_value(f, depth)?;
                }
            }
            ShapeTokKind::Word => shape_word(tok.text, &toks, &mut pos, &mut frames)?,
            ShapeTokKind::Sym => shape_symbol(tok.text, &toks, &mut pos, &mut frames)?,
        }
    }
    if frames.len() == 1 {
        shape_finish(&mut frames[0])?;
    }
    Ok(estimate)
}
