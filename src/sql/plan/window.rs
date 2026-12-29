use super::*;

/// Resolved `WINDOW JOIN` parameters (design the window-join design notes).
/// Time expressions are planned over the join's combined
/// `left ++ right` column space (right-side indexes already shifted
/// past `left_width`), matching the `ON` expression convention.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowJoinPlan {
    /// Window-start offset from the left time in ns (`None` = −∞).
    pub lo_offset_ns: Option<i64>,
    /// Window-end offset from the left time in ns (`None` = +∞).
    pub hi_offset_ns: Option<i64>,
    /// `true` = `WJ` (prevailing row included); `false` = `WJ1`.
    pub prevailing: bool,
    /// Left time expression (left-side columns only).
    pub left_time: Expr,
    /// Right time expression (right-side columns only, shifted).
    pub right_time: Expr,
    /// Width of the left side's output schema.
    pub left_width: usize,
}

/// Which window function a [`WindowDef`] computes.
#[derive(Debug, Clone, PartialEq)]
pub enum WindowFunc {
    /// `row_number()`
    RowNumber,
    /// `rank()`
    Rank,
    /// `dense_rank()`
    DenseRank,
    /// `lag(x[, n[, default]])`
    Lag,
    /// `lead(x[, n[, default]])`
    Lead,
    /// `first_value(x)`
    FirstValue,
    /// `last_value(x)`
    LastValue,
    /// `sum/avg/min/max/count(x)` over the frame.
    Agg(AggFunc),
    /// `mavg/mavg/msum/mmin/mmax/mcount/mdev(x, n)` over the trailing
    /// `n` rows of the current partition. `offset` carries `n`.
    Moving(AggFunc),
    /// `deltas(x)` — the difference from the previous row in-partition.
    Deltas,
    /// `ratios(x)` — `x / previous x` in-partition.
    Ratios,
    /// `fills(x)` — forward-fill NULLs in-partition.
    Fills,
    /// `ema(x, n)` — span-`n` exponential moving average over the whole
    /// partition prefix. `offset` carries `n`; alpha is `2/(n+1)`.
    Ema,
    /// `percent_rank()` — `(rank-1)/(partition_rows-1)` (0 for a
    /// single-row partition), peer-aware. Result type `double`.
    PercentRank,
    /// `cume_dist()` — rows preceding or peer / partition rows. Result
    /// type `double`.
    CumeDist,
    /// `ntile(n)` — bucket number 1..=n, as equal as possible. `offset`
    /// carries `n`. Result type `integer` (PostgreSQL).
    Ntile,
    /// `nth_value(x, n)` — the `n`-th (1-based) value in the frame
    /// counting from the frame's first row. `offset` carries `n`.
    NthValue,
    /// `prds(x)` — running (cumulative) product within the partition.
    Prds,
    /// `differ(x)` — `true` where `x` differs from the previous row in
    /// the partition (`IS DISTINCT FROM` semantics), `true` for the
    /// first row. Result type `boolean`.
    Differ,
}

/// Frame exclusion (`EXCLUDE CURRENT ROW` / `GROUP` / `TIES`):
/// rows removed from the frame before aggregation. sqlparser has no
/// `EXCLUDE` field, so the pre-parse rewrite encodes it as a wrapper
/// function the planner unwraps (M4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowExclude {
    /// No exclusion clause.
    None,
    /// `EXCLUDE CURRENT ROW`.
    CurrentRow,
    /// `EXCLUDE GROUP`: the current row's peer group.
    Group,
    /// `EXCLUDE TIES`: the current row's peers (current row kept).
    Ties,
}

/// An explicit window frame (`ROWS`/`RANGE`/`GROUPS` units, plus the
/// `EXCLUDE` clause).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowFrame {
    /// `true` for `ROWS`, `false` for `RANGE`/`GROUPS`.
    pub rows: bool,
    /// `true` for `GROUPS` (bounds count peer groups, not rows).
    pub groups: bool,
    /// Frame start bound.
    pub start: FrameBound,
    /// Frame end bound.
    pub end: FrameBound,
    /// Frame exclusion clause.
    pub exclude: WindowExclude,
}

/// One `ORDER BY` key inside a window `OVER`.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowOrder {
    /// Planned sort-key expression.
    pub expr: Expr,
    /// `DESC` (default `ASC`).
    pub desc: bool,
    /// Explicit `NULLS FIRST` (`Some(true)`) / `NULLS LAST` (`Some(false)`).
    pub nulls_first: Option<bool>,
}

/// One registered window function.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowDef {
    /// Which function.
    pub func: WindowFunc,
    /// Value argument (`None` for row_number/rank/dense_rank/count(*)).
    pub arg: Option<Expr>,
    /// Second value argument for the two-operand aggregates used as
    /// window functions (`corr(y, x)`, `covar_pop/samp`, `regr_*`), in
    /// the same order the user wrote them (`arg` is the first operand).
    pub arg2: Option<Expr>,
    /// `count(*)` form.
    pub star: bool,
    /// Lag/lead offset (rows).
    pub offset: u64,
    /// Lag/lead default expression.
    pub default: Option<Expr>,
    /// `PARTITION BY` expressions.
    pub partition_by: Vec<Expr>,
    /// `ORDER BY` keys.
    pub order_by: Vec<WindowOrder>,
    /// Inline `ORDER BY` inside the `array_agg(... ORDER BY ...)` call with
    /// `OVER`. These keys order the collected array but do not affect the
    /// window's partitioning or frame (unlike `order_by`).
    pub collect_order: Vec<WindowOrder>,
    /// Explicit frame, when given.
    pub frame: Option<WindowFrame>,
    /// Result type.
    pub ty: SqlType,
}

/// `WINDOW JOIN ON (...)` holds equality keys between the two sides
/// (or `TRUE` for a global group); anything else is rejected.
pub(super) fn validate_window_on_keys(on: Option<&Expr>, lwidth: usize) -> Result<()> {
    let Some(on_expr) = on else {
        return Ok(());
    };
    let bad = || {
        Error::Unsupported(
            "WINDOW JOIN ON (...) supports only equality keys between the left and right \
             sides (e.g. ON (t.sym = q.sym)); use TIME (...)/RANGE BETWEEN for the time \
             condition and express other filters as aggregate arguments"
                .to_string(),
        )
    };
    let mut conjuncts: Vec<&Expr> = Vec::new();
    top_conjuncts(on_expr, &mut conjuncts);
    for conj in conjuncts {
        if matches!(conj, Expr::Literal(Value::Bool(true))) {
            continue;
        }
        match conj {
            Expr::Binary {
                op: BinaryOp::Eq,
                left,
                right,
                ..
            } => {
                let a = expr_col_set(left);
                let b = expr_col_set(right);
                if a.is_empty() || b.is_empty() {
                    return Err(bad());
                }
                let a_left = a.iter().all(|&c| c < lwidth);
                let a_right = a.iter().all(|&c| c >= lwidth);
                let b_left = b.iter().all(|&c| c < lwidth);
                let b_right = b.iter().all(|&c| c >= lwidth);
                if (a_left && b_right) || (a_right && b_left) {
                    continue;
                }
                return Err(bad());
            }
            _ => return Err(bad()),
        }
    }
    Ok(())
}

/// Resolve one side's WINDOW JOIN time expression: the explicit
/// `TIME (...)` text planned against that side alone, or the side's
/// first TIMESTAMP (designated) column.
pub(super) fn plan_window_time(
    engine: &crate::Engine,
    ctx: &PlanCtx,
    text: Option<&str>,
    cols: &[CombinedColumn],
    side: &str,
) -> Result<Expr> {
    if let Some(text) = text {
        let ast = parse_alter_using_text(text)?;
        let mut dummy_aggs: Vec<AggregateDef> = Vec::new();
        let mut dummy_windows: Vec<WindowDef> = Vec::new();
        let mut planner = ExprPlanner {
            depth: 0,
            columns: cols,
            engine,
            ctx,
            aliases: &HashMap::new(),
            alias_mode: false,
            aggregates: &mut dummy_aggs,
            windows: &mut dummy_windows,
            allow_window: false,
            in_agg_arg: false,
            named_windows: &[],
        };
        let planned = planner.plan(&ast, false)?;
        match planned.ty() {
            SqlType::Timestamp
            | SqlType::TimestampTz
            | SqlType::Date
            | SqlType::Long
            | SqlType::Null => {}
            other => {
                return type_error(format!(
                    "WINDOW JOIN TIME {side} expression must be a timestamp, got {other}"
                ))
            }
        }
        Ok(planned)
    } else {
        cols.iter()
            .position(|c| {
                matches!(
                    c.ty,
                    SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date
                )
            })
            .map(|idx| Expr::Column {
                idx,
                name: cols[idx].name.clone(),
                ty: cols[idx].ty,
            })
            .ok_or_else(|| {
                Error::Unsupported(format!(
                    "WINDOW JOIN requires a designated timestamp column on the {side} side, \
                     or an explicit TIME (<left>, <right>) clause"
                ))
            })
    }
}

/// Whether a source tree contains a WINDOW JOIN node anywhere.
pub(super) fn source_contains_window(source: &SourcePlan) -> bool {
    match source {
        SourcePlan::Join {
            left,
            right,
            join_type,
            ..
        } => {
            *join_type == JoinType::Window
                || source_contains_window(left)
                || source_contains_window(right)
        }
        // A WINDOW JOIN inside a derived table / CTE body belongs to
        // that inner SELECT (checked when it is planned); it does not
        // make this SELECT a window join.
        SourcePlan::Derived { .. } | SourcePlan::CteRef { .. } | SourcePlan::Table { .. } => false,
    }
}

/// The window plan (and ON expression) when `source`'s root is a
/// WINDOW JOIN node.
pub(super) fn window_root_plan(source: &SourcePlan) -> Option<(WindowJoinPlan, Option<Expr>)> {
    match source {
        SourcePlan::Join {
            join_type,
            on,
            window,
            ..
        } if *join_type == JoinType::Window => window.clone().map(|w| (w, on.clone())),
        _ => None,
    }
}

/// Nanoseconds for an `INTERVAL '<n>' <unit>` frame bound (through
/// `Nested` layers). `Ok(None)` = not an interval literal at all;
/// calendar units (year/month/...) and `TO` ranges are refused rather
/// than approximated, because their length depends on the current
/// row's timestamp.
pub(super) fn window_range_interval_ns(ast: &AstExpr) -> Result<Option<i64>> {
    match ast {
        AstExpr::Nested(inner) => window_range_interval_ns(inner),
        AstExpr::Interval(iv) => {
            if iv.last_field.is_some() {
                return unsupported(
                    "RANGE frame interval with a TO field (e.g. INTERVAL '1:30' MINUTE TO SECOND)",
                );
            }
            let lead = match &iv.leading_field {
                None => {
                    // A bare string literal inside INTERVAL '' that the
                    // shared parser rejects (month/year units) yields
                    // None here and is refused by the caller.
                    return Ok(super::super::pg_compat::interval_literal_ns(ast));
                }
                Some(lead) => lead.clone(),
            };
            let unit_ns: i128 = match lead {
                sast::DateTimeField::Week(_) | sast::DateTimeField::Weeks => {
                    7 * 86_400 * 1_000_000_000i128
                }
                sast::DateTimeField::Day | sast::DateTimeField::Days => 86_400 * 1_000_000_000i128,
                sast::DateTimeField::Hour | sast::DateTimeField::Hours => 3_600 * 1_000_000_000i128,
                sast::DateTimeField::Minute | sast::DateTimeField::Minutes => {
                    60 * 1_000_000_000i128
                }
                sast::DateTimeField::Second | sast::DateTimeField::Seconds => 1_000_000_000i128,
                sast::DateTimeField::Millisecond | sast::DateTimeField::Milliseconds => {
                    1_000_000i128
                }
                sast::DateTimeField::Microsecond | sast::DateTimeField::Microseconds => 1_000i128,
                sast::DateTimeField::Nanosecond | sast::DateTimeField::Nanoseconds => 1i128,
                sast::DateTimeField::Year
                | sast::DateTimeField::Years
                | sast::DateTimeField::Month
                | sast::DateTimeField::Months
                | sast::DateTimeField::Quarter
                | sast::DateTimeField::Century
                | sast::DateTimeField::Decade
                | sast::DateTimeField::Millenium
                | sast::DateTimeField::Millennium => {
                    return unsupported(
                        "RANGE frame interval with a calendar unit (year/month); its length varies by row (use days or smaller)",
                    );
                }
                other => {
                    return unsupported(format!(
                        "RANGE frame interval unit {other} (supported: week/day/hour/minute/second/ms/us/ns)"
                    ));
                }
            };
            let text = match iv.value.as_ref() {
                AstExpr::Value(v) => match &**v {
                    sast::Value::SingleQuotedString(s) => s.clone(),
                    sast::Value::Number(s, _) => s.clone(),
                    _ => {
                        return Ok(None);
                    }
                },
                AstExpr::Nested(inner) => match inner.as_ref() {
                    AstExpr::Value(v) => match &**v {
                        sast::Value::SingleQuotedString(s) => s.clone(),
                        sast::Value::Number(s, _) => s.clone(),
                        _ => return Ok(None),
                    },
                    _ => return Ok(None),
                },
                _ => return Ok(None),
            };
            let n: f64 = match text.trim().parse() {
                Ok(n) => n,
                Err(_) => return Ok(None),
            };
            let total = (n * unit_ns as f64).round();
            if !total.is_finite() || total.abs() > i64::MAX as f64 {
                return type_error("RANGE frame interval is too large");
            }
            Ok(Some(total as i64))
        }
        AstExpr::Value(v) => match &**v {
            // An untyped string literal coerces to `interval` in
            // PostgreSQL frame bounds (`RANGE BETWEEN '1 minute'...`
            // is not valid PG, but `'1 minute'::interval` reaches the
            // interval arm below; a plain literal is accepted here
            // only when it parses as a fixed-length interval).
            sast::Value::SingleQuotedString(s) => Ok(super::super::pg_compat::parse_interval_ns(s)),
            _ => Ok(None),
        },
        _ => Ok(super::super::pg_compat::interval_literal_ns(ast)),
    }
}

/// Parse an explicit `OVER` frame. `ROWS` offsets, the
/// UNBOUNDED/CURRENT ROW `RANGE` forms, and `RANGE` offset bounds
/// (PostgreSQL rules: exactly one ORDER BY key; an interval offset
/// for a timestamp key, a matching numeric offset for an
/// integer/float key) are supported.
fn parse_window_frame(
    f: &sast::WindowFrame,
    order_tys: &[SqlType],
    exclude: WindowExclude,
) -> Result<WindowFrame> {
    let (rows, groups) = match f.units {
        sast::WindowFrameUnits::Rows => (true, false),
        sast::WindowFrameUnits::Range => (false, false),
        sast::WindowFrameUnits::Groups => (false, true),
    };
    let has_range_offset = |b: &sast::WindowFrameBound| {
        matches!(
            b,
            sast::WindowFrameBound::Preceding(Some(_)) | sast::WindowFrameBound::Following(Some(_))
        )
    };
    let (start, end) = if !rows
        && !groups
        && (has_range_offset(&f.start_bound) || f.end_bound.as_ref().is_some_and(has_range_offset))
    {
        if order_tys.len() != 1 {
            return type_error(
                "RANGE with offset PRECEDING/FOLLOWING requires one ORDER BY expression",
            );
        }
        let order_ty = order_tys[0];
        let start = parse_range_bound_ast(&f.start_bound, order_ty)?;
        let end = match &f.end_bound {
            None => FrameBound::CurrentRow,
            Some(b) => parse_range_bound_ast(b, order_ty)?,
        };
        (start, end)
    } else {
        let start = parse_frame_bound_ast(&f.start_bound)?;
        let end = match &f.end_bound {
            None => FrameBound::CurrentRow,
            Some(b) => parse_frame_bound_ast(b)?,
        };
        (start, end)
    };
    if matches!(start, FrameBound::UnboundedFollowing) {
        return type_error("window frame cannot start with UNBOUNDED FOLLOWING");
    }
    if matches!(end, FrameBound::UnboundedPreceding) {
        return type_error("window frame cannot end with UNBOUNDED PRECEDING");
    }
    // PostgreSQL rejects impossible bound orderings instead of silently
    // evaluating them as empty frames (SQLSTATE 42P20, windowing_error).
    // A frame that starts after the current row cannot extend backwards to
    // CURRENT ROW or to a PRECEDING bound; likewise a frame starting at
    // CURRENT ROW cannot end at a PRECEDING bound. Reversed *valid* frames
    // (e.g. 2 PRECEDING AND 1 PRECEDING, 1 FOLLOWING AND 2 FOLLOWING) are
    // unaffected: their end is still later than their start.
    let is_preceding =
        |b: FrameBound| matches!(b, FrameBound::Preceding(_) | FrameBound::RangePreceding(_));
    let is_following =
        |b: FrameBound| matches!(b, FrameBound::Following(_) | FrameBound::RangeFollowing(_));
    if is_following(start) && (is_preceding(end) || end == FrameBound::CurrentRow) {
        return type_error(if is_preceding(end) {
            "frame starting from following row cannot end with preceding row"
        } else {
            "frame starting from following row cannot end with current row"
        });
    }
    if start == FrameBound::CurrentRow && is_preceding(end) {
        return type_error("frame ending at preceding row cannot start with current row");
    }
    if !rows && !groups {
        for b in [start, end] {
            if matches!(b, FrameBound::Preceding(_) | FrameBound::Following(_)) {
                return unsupported(
                    "RANGE frames with row-count offsets (use ROWS for row offsets, or an interval/numeric offset for RANGE)",
                );
            }
        }
    }
    Ok(WindowFrame {
        rows,
        groups,
        start,
        end,
        exclude,
    })
}

/// Window size for a moving aggregate given without an explicit second
/// argument: `ROWS BETWEEN (n-1) PRECEDING AND CURRENT ROW`.
fn moving_window_size(name: &str, frame: Option<WindowFrame>) -> Result<u64> {
    match frame {
        Some(fr)
            if fr.rows
                && matches!(fr.end, FrameBound::CurrentRow)
                && matches!(fr.start, FrameBound::Preceding(_)) =>
        {
            let FrameBound::Preceding(k) = fr.start else {
                unreachable!()
            };
            Ok(k.saturating_add(1))
        }
        _ => Err(Error::TypeError(format!(
            "{name} requires a row-count argument, e.g. {name}(x, 3), or a ROWS n PRECEDING frame"
        ))),
    }
}

/// Map an internal window-EXCLUDE wrapper function name (inserted by
/// the pre-parse rewrite, since sqlparser has no `EXCLUDE` frame
/// field) to its exclusion mode.
pub(super) fn window_exclude_wrapper(name: &str) -> Option<WindowExclude> {
    Some(match name {
        "__esuyo_win_exclude_current_row" => WindowExclude::CurrentRow,
        "__esuyo_win_exclude_group" => WindowExclude::Group,
        "__esuyo_win_exclude_ties" => WindowExclude::Ties,
        _ => return None,
    })
}

/// Decode a named-window definition name rewritten by the
/// pre-parse EXCLUDE pass (`w__esuyo_exclude_ties`): returns the
/// base (normalised) name and the exclusion it encodes. Names
/// without the suffix decode to [`WindowExclude::None`].
fn window_name_exclude_suffix(norm_name: &str) -> (String, WindowExclude) {
    for (suffix, mode) in [
        ("__esuyo_exclude_current_row", WindowExclude::CurrentRow),
        ("__esuyo_exclude_group", WindowExclude::Group),
        ("__esuyo_exclude_ties", WindowExclude::Ties),
    ] {
        if let Some(base) = norm_name.strip_suffix(suffix) {
            if !base.is_empty() {
                return (base.to_string(), mode);
            }
        }
    }
    (norm_name.to_string(), WindowExclude::None)
}

impl<'a> ExprPlanner<'a> {
    fn register_window(&mut self, def: WindowDef) -> Expr {
        if let Some(pos) = self.windows.iter().position(|d| *d == def) {
            return Expr::Window {
                id: pos,
                ty: self.windows[pos].ty,
            };
        }
        let id = self.windows.len();
        let ty = def.ty;
        self.windows.push(def);
        Expr::Window { id, ty }
    }

    /// Resolve `OVER name` / `OVER (name...)` / chained named windows
    /// against the owning SELECT's `WINDOW` definitions, following
    /// PostgreSQL's merge rules: a referencing window may add a
    /// PARTITION BY / ORDER BY / frame only when the referenced window
    /// does not already specify that clause (overriding one is an
    /// error, never a silent replacement). Circular definitions and
    /// unknown names are errors.
    fn resolve_window_spec(
        &self,
        spec: &sast::WindowSpec,
        is_copy: bool,
    ) -> Result<(sast::WindowSpec, WindowExclude)> {
        self.resolve_window_spec_inner(spec, &mut Vec::new(), is_copy)
    }

    fn resolve_window_spec_inner(
        &self,
        spec: &sast::WindowSpec,
        seen: &mut Vec<String>,
        is_copy: bool,
    ) -> Result<(sast::WindowSpec, WindowExclude)> {
        let Some(name_ident) = &spec.window_name else {
            return Ok((spec.clone(), WindowExclude::None));
        };
        let name = norm_ident(name_ident);
        if seen.contains(&name) {
            return type_error(format!(
                "circular window definition involving window {name:?} (WINDOW clause)"
            ));
        }
        let def = self
            .named_windows
            .iter()
            .find(|d| norm_ident(&d.0) == name)
            .ok_or_else(|| {
                Error::TypeError(format!(
                    "window {name:?} does not exist (no WINDOW definition with that name)"
                ))
            })?;
        // The definition's (pre-parse rewritten) name may encode an
        // EXCLUDE clause (`w__esuyo_exclude_ties`); it propagates
        // through chained definitions exactly like the frame does.
        let (_, def_exclude) = window_name_exclude_suffix(&norm_ident(&def.0));
        seen.push(name.clone());
        let base_raw = match &def.1 {
            sast::NamedWindowExpr::NamedWindow(id) => sast::WindowSpec {
                window_name: Some(id.clone()),
                partition_by: Vec::new(),
                order_by: Vec::new(),
                window_frame: None,
            },
            sast::NamedWindowExpr::WindowSpec(s) => s.clone(),
        };
        let (base, base_exclude) = self.resolve_window_spec_inner(&base_raw, seen, true)?;
        // PostgreSQL refuses to *copy* a window definition that
        // carries a frame clause (`OVER (w)`, `w2 AS (w...)`):
        // `cannot copy window "w" because it has a frame clause`
        // (42P20). A bare `OVER w` reference is not a copy and
        // keeps the frame (including its EXCLUDE).
        if is_copy && base.window_frame.is_some() {
            // Strip any encoded EXCLUDE suffix so the message
            // names the window as the user wrote it.
            let (disp_name, _) = window_name_exclude_suffix(&name);
            return type_error(format!(
                "cannot copy window {disp_name:?} because it has a frame clause"
            ));
        }
        let exclude = if def_exclude != WindowExclude::None {
            def_exclude
        } else {
            base_exclude
        };
        let partition_by = if !spec.partition_by.is_empty() {
            if !base.partition_by.is_empty() {
                return type_error(format!(
                    "cannot override PARTITION BY clause of window {name:?} (WINDOW clause)"
                ));
            }
            spec.partition_by.clone()
        } else {
            base.partition_by
        };
        let order_by = if !spec.order_by.is_empty() {
            if !base.order_by.is_empty() {
                return type_error(format!(
                    "cannot override ORDER BY clause of window {name:?} (WINDOW clause)"
                ));
            }
            spec.order_by.clone()
        } else {
            base.order_by
        };
        let window_frame = if spec.window_frame.is_some() {
            if base.window_frame.is_some() {
                return type_error(format!(
                    "cannot override frame clause of window {name:?} (WINDOW clause)"
                ));
            }
            spec.window_frame.clone()
        } else {
            base.window_frame
        };
        Ok((
            sast::WindowSpec {
                window_name: None,
                partition_by,
                order_by,
                window_frame,
            },
            exclude,
        ))
    }

    // Both the branch's EXCLUDE frame clause and main's aggregate
    // ORDER BY are threaded through (8 args after the merge).
    pub(super) fn plan_window(
        &mut self,
        name: &str,
        arg_asts: &[sast::FunctionArg],
        distinct: bool,
        over: &sast::WindowType,
        filter: Option<Expr>,
        exclude: WindowExclude,
        agg_order: Vec<AggregateOrder>,
    ) -> Result<Expr> {
        let raw_spec = match over {
            sast::WindowType::WindowSpec(spec) => spec.clone(),
            sast::WindowType::NamedWindow(id) => sast::WindowSpec {
                window_name: Some(id.clone()),
                partition_by: Vec::new(),
                order_by: Vec::new(),
                window_frame: None,
            },
        };
        // PostgreSQL: EXCLUDE is part of the frame clause, so it
        // requires an explicit frame in the same inline window
        // definition (`OVER (ORDER BY x EXCLUDE GROUP)` and
        // `OVER (w EXCLUDE GROUP)` are syntax errors).
        if exclude != WindowExclude::None && raw_spec.window_frame.is_none() {
            return type_error("EXCLUDE requires an explicit window frame");
        }
        // `OVER (w...)` copies the named window; bare `OVER w`
        // merely references it (see `resolve_window_spec_inner`).
        let is_copy = matches!(over, sast::WindowType::WindowSpec(_));
        let (spec, named_exclude) = self.resolve_window_spec(&raw_spec, is_copy)?;
        // An exclusion encoded in a named definition applies when
        // the inline form carries none (inline wins; both present
        // with separate frames already errored in resolution).
        let exclude = if exclude != WindowExclude::None {
            exclude
        } else {
            named_exclude
        };
        if exclude != WindowExclude::None && spec.window_frame.is_none() {
            return type_error("EXCLUDE requires an explicit window frame");
        }
        // Arguments, partition/order keys and defaults may not contain
        // aggregates or nested windows.
        let saved_allow_window = self.allow_window;
        self.allow_window = false;
        let planned =
            self.plan_window_inner(name, arg_asts, distinct, &spec, filter, exclude, agg_order);
        self.allow_window = saved_allow_window;
        planned
    }

    fn plan_window_inner(
        &mut self,
        name: &str,
        arg_asts: &[sast::FunctionArg],
        distinct: bool,
        spec: &sast::WindowSpec,
        filter: Option<Expr>,
        exclude: WindowExclude,
        agg_order: Vec<AggregateOrder>,
    ) -> Result<Expr> {
        // FILTER is folded into the value argument of the aggregate
        // window functions (sum/avg/min/max/count and the moving
        // aggregates) by `wrap_filter_arg`; `first`/`last` keep a
        // genuine NULL extremal value (#293), so their FILTER is
        // instead carried as the def's second operand (a row flag)
        // and only passing rows compete for the frame edge (#598).
        // Every other window function has no aggregate input to
        // filter.
        if filter.is_some()
            && !matches!(
                name,
                "first"
                    | "last"
                    | "sum"
                    | "avg"
                    | "min"
                    | "max"
                    | "count"
                    | "corr"
                    | "cor"
                    | "covar_samp"
                    | "covariance"
                    | "cov"
                    | "covar_pop"
                    | "regr_slope"
                    | "regr_intercept"
                    | "regr_count"
                    | "regr_avgx"
                    | "regr_avgy"
                    | "regr_sxx"
                    | "regr_syy"
                    | "regr_sxy"
                    | "regr_r2"
                    | "mavg"
                    | "msum"
                    | "mmin"
                    | "mmax"
                    | "mcount"
                    | "mdev"
            )
        {
            return unsupported(format!("FILTER clause with window function {name}"));
        }
        let mut partition_by: Vec<Expr> = Vec::with_capacity(spec.partition_by.len());
        for ast in &spec.partition_by {
            partition_by.push(self.plan(ast, false)?);
        }
        let mut order_by: Vec<WindowOrder> = Vec::with_capacity(spec.order_by.len());
        for item in &spec.order_by {
            if item.with_fill.is_some() {
                return unsupported("ORDER BY ... WITH FILL in OVER");
            }
            let desc = match &item.options.sort {
                None | Some(sast::OrderBySort::Asc) => false,
                Some(sast::OrderBySort::Desc) => true,
                Some(sast::OrderBySort::Using(_)) => {
                    return unsupported("ORDER BY ... USING in OVER");
                }
            };
            order_by.push(WindowOrder {
                expr: self.plan(&item.expr, false)?,
                desc,
                nulls_first: item.options.nulls_first,
            });
        }
        // `exclude` is threaded into the frame by `parse_window_frame`;
        // `plan_window` already rejected EXCLUDE without an explicit
        // frame in the inline definition.
        let frame = match &spec.window_frame {
            None => None,
            Some(f) => {
                let order_tys: Vec<SqlType> = order_by.iter().map(|o| o.expr.ty()).collect();
                Some(parse_window_frame(f, &order_tys, exclude)?)
            }
        };

        let arg_expr = |planner: &mut Self, idx: usize| -> Result<Expr> {
            match arg_asts.get(idx) {
                Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e))) => {
                    planner.plan(e, false)
                }
                _ => type_error(format!(
                    "window function {name} expects expression arguments"
                )),
            }
        };

        // Second operand for the two-operand window aggregates
        // (`corr/covar_*/regr_*`); set by the aggregate arm below.
        let mut arg2: Option<Expr> = None;
        let (func, arg, star, offset, default, ty): (
            WindowFunc,
            Option<Expr>,
            bool,
            u64,
            Option<Expr>,
            SqlType,
        ) = match name {
            "row_number" => {
                if !arg_asts.is_empty() {
                    return type_error("row_number() takes no arguments");
                }
                (WindowFunc::RowNumber, None, false, 0, None, SqlType::Long)
            }
            "rank" => {
                if !arg_asts.is_empty() {
                    return type_error("rank() takes no arguments");
                }
                (WindowFunc::Rank, None, false, 0, None, SqlType::Long)
            }
            "dense_rank" => {
                if !arg_asts.is_empty() {
                    return type_error("dense_rank() takes no arguments");
                }
                (WindowFunc::DenseRank, None, false, 0, None, SqlType::Long)
            }
            "percent_rank" => {
                if !arg_asts.is_empty() {
                    return type_error("percent_rank() takes no arguments");
                }
                if distinct {
                    return unsupported("DISTINCT in percent_rank");
                }
                (
                    WindowFunc::PercentRank,
                    None,
                    false,
                    0,
                    None,
                    SqlType::Float,
                )
            }
            "cume_dist" => {
                if !arg_asts.is_empty() {
                    return type_error("cume_dist() takes no arguments");
                }
                if distinct {
                    return unsupported("DISTINCT in cume_dist");
                }
                (WindowFunc::CumeDist, None, false, 0, None, SqlType::Float)
            }
            "ntile" => {
                if distinct {
                    return unsupported("DISTINCT in ntile");
                }
                if arg_asts.len() != 1 {
                    return type_error("ntile expects exactly one argument");
                }
                let n = match arg_asts.first() {
                    Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e))) => {
                        const_u64_literal(e).ok_or_else(|| {
                            Error::TypeError(
                                "ntile argument must be a positive integer constant".into(),
                            )
                        })?
                    }
                    _ => {
                        return type_error("ntile argument must be a positive integer constant");
                    }
                };
                if n == 0 {
                    return type_error("ntile argument must be greater than zero");
                }
                // PostgreSQL `ntile` returns `integer`.
                (WindowFunc::Ntile, None, false, n, None, SqlType::Int)
            }
            "nth_value" => {
                if distinct {
                    return unsupported("DISTINCT in nth_value");
                }
                if arg_asts.len() != 2 {
                    return type_error("nth_value expects exactly two arguments");
                }
                let a = arg_expr(self, 0)?;
                let n = match arg_asts.get(1) {
                    Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e))) => {
                        const_u64_literal(e).ok_or_else(|| {
                            Error::TypeError(
                                "nth_value argument must be a positive integer constant".into(),
                            )
                        })?
                    }
                    _ => {
                        return type_error(
                            "nth_value argument must be a positive integer constant",
                        );
                    }
                };
                if n == 0 {
                    return type_error("nth_value argument must be greater than zero");
                }
                let ty = a.ty();
                (WindowFunc::NthValue, Some(a), false, n, None, ty)
            }
            "lag" | "lead" => {
                if arg_asts.is_empty() || arg_asts.len() > 3 {
                    return type_error(format!("{name} expects 1 to 3 arguments"));
                }
                let a = arg_expr(self, 0)?;
                let off = match arg_asts.get(1) {
                    None => 1,
                    Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e))) => {
                        const_u64_literal(e).ok_or_else(|| {
                            Error::TypeError(format!(
                                "{name} offset must be a non-negative integer constant"
                            ))
                        })?
                    }
                    _ => {
                        return type_error(format!(
                            "{name} offset must be a non-negative integer constant"
                        ));
                    }
                };
                let dflt = match arg_asts.get(2) {
                    None => None,
                    Some(_) => Some(arg_expr(self, 2)?),
                };
                let ty = a.ty();
                (
                    if name == "lag" {
                        WindowFunc::Lag
                    } else {
                        WindowFunc::Lead
                    },
                    Some(a),
                    false,
                    off,
                    dflt,
                    ty,
                )
            }
            "first_value" => {
                if arg_asts.len() != 1 {
                    return type_error("first_value expects exactly one argument");
                }
                let a = arg_expr(self, 0)?;
                let ty = a.ty();
                (WindowFunc::FirstValue, Some(a), false, 0, None, ty)
            }
            "last_value" => {
                if arg_asts.len() != 1 {
                    return type_error("last_value expects exactly one argument");
                }
                let a = arg_expr(self, 0)?;
                let ty = a.ty();
                (WindowFunc::LastValue, Some(a), false, 0, None, ty)
            }
            "mavg" | "msum" | "mmin" | "mmax" | "mcount" | "mdev" | "mmed" => {
                if distinct {
                    return unsupported(format!("DISTINCT in {name}"));
                }
                let mut star = arg_asts.len() == 1
                    && matches!(
                        arg_asts[0],
                        sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Wildcard)
                    );
                if star && name != "mcount" {
                    return type_error(format!("{name}(*) is not supported"));
                }
                let (mut arg, n) = if star {
                    (None, moving_window_size(name, frame)?)
                } else {
                    if arg_asts.is_empty() || arg_asts.len() > 2 {
                        return type_error(format!("{name} expects (value, n) arguments"));
                    }
                    let a = arg_expr(self, 0)?;
                    require_numeric(a.ty(), name)?;
                    let n = match arg_asts.get(1) {
                        Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e))) => {
                            let n = const_u64_literal(e).ok_or_else(|| {
                                Error::TypeError(format!(
                                    "{name} window size must be a positive integer constant"
                                ))
                            })?;
                            // A frame, when present, must agree with the
                            // argument so there is one unambiguous window.
                            if let Some(fr) = frame {
                                if moving_window_size(name, Some(fr))? != n {
                                    return type_error(format!(
                                        "{name} window size disagrees with the OVER frame"
                                    ));
                                }
                            }
                            n
                        }
                        None => moving_window_size(name, frame)?,
                        _ => {
                            return type_error(format!(
                                "{name} window size must be a non-negative integer constant"
                            ))
                        }
                    };
                    (Some(wrap_filter_arg(&filter, a)), n)
                };
                if filter.is_some() && star {
                    // mcount(*) FILTER (...): count the passing rows.
                    arg = Some(filter_count_arg(&filter));
                    star = false;
                }
                if n == 0 {
                    return type_error(format!("{name} window size must be positive"));
                }
                let func = match name {
                    "mavg" => WindowFunc::Moving(AggFunc::Avg),
                    "msum" => WindowFunc::Moving(AggFunc::Sum),
                    "mmin" => WindowFunc::Moving(AggFunc::Min),
                    "mmax" => WindowFunc::Moving(AggFunc::Max),
                    "mcount" => WindowFunc::Moving(AggFunc::Count),
                    "mmed" => WindowFunc::Moving(AggFunc::Median),
                    _ => WindowFunc::Moving(AggFunc::StddevSamp), // mdev
                };
                let ty = match name {
                    "mcount" => SqlType::Long,
                    "mavg" | "mdev" => SqlType::Float,
                    "mmed" => {
                        // Same result-type rule as the `median`
                        // aggregate: integer inputs report as float
                        // (the even-n average need not be integral).
                        let aty = arg.as_ref().map(|a| a.ty()).unwrap_or(SqlType::Null);
                        if aty.is_integer() || aty == SqlType::Null {
                            SqlType::Float
                        } else {
                            aty
                        }
                    }
                    "msum" => {
                        numeric_result_ty(arg.as_ref().map(|a| a.ty()).unwrap_or(SqlType::Long))
                    }
                    _ => arg.as_ref().map(|a| a.ty()).unwrap_or(SqlType::Long),
                };
                (func, arg, star, n, None, ty)
            }
            "ema" => {
                if distinct {
                    return unsupported("DISTINCT in ema");
                }
                if arg_asts.len() != 2 {
                    return type_error("ema expects exactly two arguments: ema(value, span)");
                }
                if frame.is_some() {
                    return unsupported(
                        "ema OVER (...) with a frame (ema always uses the whole prefix)",
                    );
                }
                let a = arg_expr(self, 0)?;
                require_numeric(a.ty(), "ema")?;
                let span = match arg_asts.get(1) {
                    Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e))) => {
                        let n = const_u64_literal(e).ok_or_else(|| {
                            Error::TypeError("ema span must be a positive integer constant".into())
                        })?;
                        if n == 0 {
                            return type_error("ema span must be positive");
                        }
                        n
                    }
                    _ => {
                        return type_error("ema span must be a positive integer constant");
                    }
                };
                (WindowFunc::Ema, Some(a), false, span, None, SqlType::Float)
            }
            "deltas" | "ratios" => {
                if distinct {
                    return unsupported(format!("DISTINCT in {name}"));
                }
                if arg_asts.len() != 1 {
                    return type_error(format!("{name} expects exactly one argument"));
                }
                let a = arg_expr(self, 0)?;
                require_numeric(a.ty(), name)?;
                let ty = if name == "ratios" {
                    SqlType::Float
                } else {
                    a.ty()
                };
                let func = if name == "ratios" {
                    WindowFunc::Ratios
                } else {
                    WindowFunc::Deltas
                };
                (func, Some(a), false, 0, None, ty)
            }
            "fills" => {
                if distinct {
                    return unsupported("DISTINCT in fills");
                }
                if arg_asts.len() != 1 {
                    return type_error("fills expects exactly one argument");
                }
                let a = arg_expr(self, 0)?;
                let ty = a.ty();
                (WindowFunc::Fills, Some(a), false, 0, None, ty)
            }
            "prds" => {
                if distinct {
                    return unsupported("DISTINCT in prds");
                }
                if arg_asts.len() != 1 {
                    return type_error("prds expects exactly one argument");
                }
                if frame.is_some() {
                    return unsupported(
                        "prds OVER (...) with a frame (prds always uses the whole partition prefix)",
                    );
                }
                let a = arg_expr(self, 0)?;
                require_numeric(a.ty(), "prds")?;
                // Exact decimal product for numeric input; integer
                // products accumulate in i128 and overflow is an error
                // (never a silent clamp); float/real stay float.
                let ty = match a.ty() {
                    SqlType::Numeric(_) => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
                    SqlType::Float | SqlType::Real => SqlType::Float,
                    _ => SqlType::Long,
                };
                (WindowFunc::Prds, Some(a), false, 0, None, ty)
            }
            "differ" => {
                if distinct {
                    return unsupported("DISTINCT in differ");
                }
                if arg_asts.len() != 1 {
                    return type_error("differ expects exactly one argument");
                }
                if frame.is_some() {
                    return unsupported(
                        "differ OVER (...) with a frame (differ always uses the whole partition prefix)",
                    );
                }
                let a = arg_expr(self, 0)?;
                (WindowFunc::Differ, Some(a), false, 0, None, SqlType::Bool)
            }
            _ => {
                let agg = AggFunc::from_name(name)
                    .ok_or_else(|| Error::Unsupported(format!("window function {name}")))?;
                if !matches!(
                    agg,
                    AggFunc::Sum
                        | AggFunc::Avg
                        | AggFunc::Min
                        | AggFunc::Max
                        | AggFunc::Count
                        | AggFunc::StddevSamp
                        | AggFunc::StddevPop
                        | AggFunc::VarSamp
                        | AggFunc::VarPop
                        | AggFunc::Median
                        | AggFunc::ArrayAgg
                        | AggFunc::First
                        | AggFunc::Last
                        | AggFunc::Corr
                        | AggFunc::CovarSamp
                        | AggFunc::CovarPop
                        | AggFunc::Ext(
                            ExtAggFunc::RegrSlope
                                | ExtAggFunc::RegrIntercept
                                | ExtAggFunc::RegrCount
                                | ExtAggFunc::RegrAvgx
                                | ExtAggFunc::RegrAvgy
                                | ExtAggFunc::RegrSxx
                                | ExtAggFunc::RegrSyy
                                | ExtAggFunc::RegrSxy
                                | ExtAggFunc::RegrR2
                        )
                ) {
                    return unsupported(format!(
                        "window aggregate {} (only sum/avg/min/max/count/stddev/variance/median/array_agg/corr/covar_pop/covar_samp/regr_*/first/last are supported)",
                        agg.as_str()
                    ));
                }
                // kdb-style `first(x)` / `last(x)` as window functions:
                // `first` is `first_value(x)` over the frame and `last`
                // is the last value in the frame (`last_value`), each
                // evaluated like the PostgreSQL window functions of the
                // same name (frame's first/last row, NULLs included),
                // not like the scalar aggregates (first/last non-NULL
                // in storage order). Documented in the SQL reference.
                if matches!(agg, AggFunc::First | AggFunc::Last) {
                    if arg_asts.len() != 1 {
                        return type_error(format!(
                            "window aggregate {} expects exactly one argument",
                            agg.as_str()
                        ));
                    }
                    let a = arg_expr(self, 0)?;
                    let ty = a.ty();
                    let func = if agg == AggFunc::First {
                        WindowFunc::FirstValue
                    } else {
                        WindowFunc::LastValue
                    };
                    // FILTER rides on `arg2` (unused by first/last
                    // value): only rows whose flag is TRUE compete
                    // for the frame edge.
                    arg2 = filter;
                    (func, Some(a), false, 0, None, ty)
                } else if matches!(
                    agg,
                    AggFunc::Corr
                        | AggFunc::CovarSamp
                        | AggFunc::CovarPop
                        | AggFunc::Ext(
                            ExtAggFunc::RegrSlope
                                | ExtAggFunc::RegrIntercept
                                | ExtAggFunc::RegrCount
                                | ExtAggFunc::RegrAvgx
                                | ExtAggFunc::RegrAvgy
                                | ExtAggFunc::RegrSxx
                                | ExtAggFunc::RegrSyy
                                | ExtAggFunc::RegrSxy
                                | ExtAggFunc::RegrR2
                        )
                ) {
                    // Two-operand aggregates (`corr(y, x)`, `covar_*`,
                    // `regr_*`): both operands ride on the window def
                    // (`arg`/`arg2`, user order) and the generic
                    // executor accumulates the pair sums over the frame,
                    // subtracting any EXCLUDEd peer interval from the
                    // prefix sums.
                    if distinct {
                        return unsupported(format!(
                            "{} (DISTINCT ...) OVER (...) (distinct window aggregates)",
                            agg.as_str()
                        ));
                    }
                    if arg_asts.len() != 2 {
                        return type_error(format!(
                            "window aggregate {} expects exactly two arguments",
                            agg.as_str()
                        ));
                    }
                    let a = wrap_filter_arg(&filter, arg_expr(self, 0)?);
                    let b = arg_expr(self, 1)?;
                    require_numeric(a.ty(), agg.as_str())?;
                    require_numeric(b.ty(), agg.as_str())?;
                    arg2 = Some(b);
                    let ty = if agg == AggFunc::Ext(ExtAggFunc::RegrCount) {
                        SqlType::Long
                    } else {
                        SqlType::Float
                    };
                    (WindowFunc::Agg(agg), Some(a), false, 0, None, ty)
                } else if distinct {
                    return unsupported(format!(
                        "{} (DISTINCT ...) OVER (...) (distinct window aggregates)",
                        agg.as_str()
                    ));
                } else {
                    let star = arg_asts.len() == 1
                        && matches!(
                            arg_asts[0],
                            sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Wildcard)
                        );
                    if star {
                        if agg != AggFunc::Count {
                            return type_error(format!(
                                "{}(*) OVER (...) is not supported",
                                agg.as_str()
                            ));
                        }
                        if filter.is_some() {
                            (
                                WindowFunc::Agg(agg),
                                Some(filter_count_arg(&filter)),
                                false,
                                0,
                                None,
                                SqlType::Long,
                            )
                        } else {
                            (WindowFunc::Agg(agg), None, true, 0, None, SqlType::Long)
                        }
                    } else {
                        if arg_asts.len() != 1 {
                            return type_error(format!(
                                "window aggregate {} expects exactly one argument",
                                agg.as_str()
                            ));
                        }
                        let a = if agg == AggFunc::ArrayAgg && filter.is_some() {
                            // The collecting window kernel keeps NULLs, so the
                            // CASE-wrap used for other window aggregates would
                            // insert spurious NULL elements.
                            return unsupported("array_agg FILTER with OVER");
                        } else {
                            wrap_filter_arg(&filter, arg_expr(self, 0)?)
                        };
                        let ty = match agg {
                            AggFunc::Count => SqlType::Long,
                            AggFunc::ArrayAgg => SqlType::Array(array_oid_for(a.ty())),
                            AggFunc::Sum => {
                                require_numeric(a.ty(), "sum")?;
                                numeric_result_ty(a.ty())
                            }
                            AggFunc::Avg => {
                                require_numeric(a.ty(), "avg")?;
                                avg_result_ty(a.ty())
                            }
                            AggFunc::StddevSamp
                            | AggFunc::StddevPop
                            | AggFunc::VarSamp
                            | AggFunc::VarPop => {
                                require_numeric(a.ty(), agg.as_str())?;
                                SqlType::Float
                            }
                            AggFunc::Median => {
                                if a.ty().is_integer() || a.ty() == SqlType::Null {
                                    SqlType::Float
                                } else {
                                    a.ty()
                                }
                            }
                            AggFunc::Min | AggFunc::Max => a.ty(),
                            _ => a.ty(),
                        };
                        (WindowFunc::Agg(agg), Some(a), false, 0, None, ty)
                    }
                }
            }
        };

        let collect_order: Vec<WindowOrder> = agg_order
            .into_iter()
            .map(|o| WindowOrder {
                expr: o.expr,
                desc: o.desc,
                nulls_first: o.nulls_first,
            })
            .collect();
        Ok(self.register_window(WindowDef {
            func,
            arg,
            arg2,
            star,
            offset,
            default,
            partition_by,
            order_by,
            collect_order,
            frame,
            ty,
        }))
    }
}
