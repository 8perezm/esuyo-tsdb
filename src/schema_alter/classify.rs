use super::*;

/// Everything a build needs beyond the spec: an engine to plan
/// USING expressions against (subqueries are rejected at plan
/// time, so any engine works), a dictionary snapshot for
/// evaluating them, and the interner for produced symbols.
pub(crate) struct AlterCtx<'a> {
    pub planner: &'a crate::Engine,
    pub dict: Arc<SymSnapshot>,
    pub interner: Interner<'a>,
}

impl<'a> AlterCtx<'a> {
    /// Context over a live engine (apply/pre-build paths).
    /// Replicated disk engines stage new-symbol interning (nothing
    /// reaches the live dictionary until publish flushes it, after
    /// the entry committed — see [`StagedInternState`]); standalone
    /// engines keep live interning exactly as before.
    pub fn for_engine(engine: &'a crate::Engine) -> AlterCtx<'a> {
        let interner = match engine.backend() {
            Backend::Disk { db } => {
                if engine.replication().is_some() {
                    Interner::staged(db, db.symbol_count())
                } else {
                    Interner::Db(db)
                }
            }
            Backend::Mem { symbols } => Interner::Mem(Arc::clone(symbols)),
        };
        AlterCtx {
            planner: engine,
            dict: engine.symbol_snapshot(),
            interner,
        }
    }

    /// Filesystem-only context (journal recovery under
    /// `Database::recover_all`): the planner is a scratch
    /// in-memory engine (USING validation there rejects
    /// subqueries before ever touching it) and the dictionary
    /// snapshot is built from the on-disk dictionary.
    pub fn for_database(db: &'a Database, planner: &'a crate::Engine) -> AlterCtx<'a> {
        AlterCtx {
            planner,
            dict: Arc::new(SymSnapshot::from_list(db.symbols())),
            interner: Interner::Db(db),
        }
    }
}

// ---------------------------------------------------------------------------
// Column classification (shared by disk build and mem transform)
// ---------------------------------------------------------------------------

/// Per-final-column data action, derived from the old schema and
/// the op list by column id (design §4.3 step 3).
#[derive(Debug, Clone)]
pub(super) enum ColAction {
    /// Values untouched: hardlink (disk) / clone (mem).
    Link { old_idx: usize },
    /// New column: materialise its default (or NULL sentinel).
    Fill { default: Option<ColumnDefault> },
    /// New column whose values come from a per-row expression
    /// (volatile DEFAULT or GENERATED ALWAYS AS (...) STORED).
    FillEval,
    /// COPY COLUMN: materialise the source column's values.
    Copy { src_old_idx: usize },
    /// Retyped (implicit matrix or USING expression).
    Convert {
        old_idx: usize,
        using_sql: Option<String>,
    },
}

pub(super) fn classify(
    old: &[ColumnDef],
    final_schema: &[ColumnDef],
    ops: &[AlterOp],
) -> Vec<ColAction> {
    let mut retype: HashMap<u32, Option<String>> = HashMap::new();
    let mut copy_src: HashMap<u32, u32> = HashMap::new();
    let mut fill_eval: HashSet<u32> = HashSet::new();
    for op in ops {
        match op {
            AlterOp::RetypeColumn { id, using_sql } => {
                retype.insert(*id, using_sql.clone());
            }
            AlterOp::CopyColumn { dst_id, src_id } => {
                copy_src.insert(*dst_id, *src_id);
            }
            AlterOp::AddColumnExprDefault { id, .. } | AlterOp::AddColumnGenerated { id, .. } => {
                fill_eval.insert(*id);
            }
            _ => {}
        }
    }
    final_schema
        .iter()
        .map(|f| {
            if let Some(old_idx) = old.iter().position(|c| c.id == f.id) {
                if let Some(using_sql) = retype.get(&f.id) {
                    if using_sql.is_none()
                        && old[old_idx].ty == f.ty
                        && old[old_idx].typmod == f.typmod
                    {
                        // Identity retype: no rewrite (design §4.4).
                        // The typmod is part of identity: a
                        // numeric tier change (same type, new
                        // typmod) changes the on-disk width and
                        // must convert, never hardlink.
                        ColAction::Link { old_idx }
                    } else {
                        ColAction::Convert {
                            old_idx,
                            using_sql: using_sql.clone(),
                        }
                    }
                } else if old[old_idx].ty != f.ty || old[old_idx].typmod != f.typmod {
                    ColAction::Convert {
                        old_idx,
                        using_sql: None,
                    }
                } else {
                    ColAction::Link { old_idx }
                }
            } else if let Some(src_id) = copy_src.get(&f.id) {
                match old.iter().position(|c| c.id == *src_id) {
                    Some(src_old_idx) => ColAction::Copy { src_old_idx },
                    None => ColAction::Fill { default: None },
                }
            } else if fill_eval.contains(&f.id) {
                ColAction::FillEval
            } else {
                ColAction::Fill {
                    default: f.default.clone(),
                }
            }
        })
        .collect()
}

/// True when no partition file bytes need rewriting: every final
/// column is a same-name `Link`. A RENAME COLUMN changes the physical
/// file name (column files are named by column), so it needs a new
/// generation build that hardlinks under the final name — treating it
/// as metadata-only would leave reads pointed at a missing file
/// (design §4.3 step 3: "renamed/reord. -> hardlink (new name)").
///
/// A DROP COLUMN (an old column id absent from the final schema)
/// needs more care than this predicate (#192, #200): on a
/// *compressed* live generation the dropped column's `.compression`
/// manifest line and encoded container would survive a
/// metadata-only publish, so the manifest would list more columns
/// than the new `.schema` and every reader/recovery/`verify-data`
/// would refuse the tree. On a *raw* live generation nothing reads
/// the dropped column's orphaned file back — readers iterate the
/// schema's columns — so DROP is the O(1) metadata-only edit it was
/// before #192, independent of row count. Round 1 forced the
/// rebuild for every DROP and regressed uncompressed tables (#200);
/// the per-partition discriminator is
/// [`partition_live_gen_names_dropped`], consulted at both decision
/// points ([`publish_partition`] under the commit lock, and
/// `leader_prebuild_alter` per partition) — never here.
pub(super) fn is_metadata_only(
    actions: &[ColAction],
    old: &[ColumnDef],
    final_schema: &[ColumnDef],
) -> bool {
    if !actions.iter().all(|a| matches!(a, ColAction::Link { .. })) {
        return false;
    }
    !old.iter().any(|c| {
        final_schema
            .iter()
            .find(|f| f.id == c.id)
            .is_some_and(|f| f.name != c.name)
    })
}

/// Column ids present in `old` but absent from `final_schema` (the
/// DROP COLUMN set of one ALTER, per basis schema).
fn dropped_column_ids(old: &[ColumnDef], final_schema: &[ColumnDef]) -> Vec<u32> {
    old.iter()
        .filter(|c| !final_schema.iter().any(|f| f.id == c.id))
        .map(|c| c.id)
        .collect()
}

/// Whether `part_root`'s live generation carries state that names a
/// dropped column and is validated against the schema on read, so a
/// metadata-only DROP would strand it (#192):
///
/// - a `.compression` manifest: it lists one line per basis-schema
///   column id (including the dropped one) and `CompressionPlan::load`
///   hard-errors on a count/id mismatch against the new `.schema`;
/// - a root `.layout` with `codec_crc != 0`: that descriptor is only
///   ever written for a compressed generation (it fences the
///   manifest + containers), so the same manifest state is present
///   even if the manifest file itself were the torn write.
///
/// Everything else that mentions columns survives a metadata-only
/// DROP unchanged, as it did before #192: the dropped column's raw
/// file (and its `<col>.gidx` sidecar, loaded only for surviving
/// grouped columns named in `.attrs`) becomes an unreferenced
/// orphan; `<cluster>.parted` and the `.layout` body/parted CRCs
/// describe the untouched survivor body (the clustering column
/// itself cannot be dropped — plan-time refusal); `.attrs`/`.cluster`
/// are rewritten by both publish paths; a live tombstone binds
/// generation + layout descriptor, both unchanged; and a live
/// UPDATE patch on the dropped column is refused before either
/// decision point (`validate_alter_against_updated`).
///
/// This is an O(1) stat/parse of two small files, evaluated per
/// partition. At publish time it runs under `commit_lock` +
/// publish gate, and COMPRESS publishes under the same commit lock
/// (its `publish_lock`), so no COMPRESS can land between this check
/// and the `.schema` write; a COMPRESS that published earlier in
/// the window (after the leader prebuild check) is seen here and
/// forces exactly this partition onto the rebuild path.
pub(super) fn partition_live_gen_names_dropped(
    part_root: &Path,
    old: &[ColumnDef],
    final_schema: &[ColumnDef],
) -> bool {
    if dropped_column_ids(old, final_schema).is_empty() {
        return false;
    }
    let storage = resolve_storage_dir(part_root);
    if crate::compression::generation_is_compressed(&storage) {
        return true;
    }
    matches!(
        crate::partition::LayoutDesc::read_from(part_root),
        Ok(Some(desc)) if desc.codec_crc != 0
    )
}

fn op_ids(ops: &[AlterOp], pick: fn(&AlterOp) -> Option<u32>) -> HashSet<u32> {
    ops.iter().filter_map(pick).collect()
}

pub(super) fn set_sorted_ids(ops: &[AlterOp]) -> HashSet<u32> {
    op_ids(ops, |op| match op {
        AlterOp::SetSortedCol { id } => Some(*id),
        _ => None,
    })
}

pub(super) fn clear_sorted_ids(ops: &[AlterOp]) -> HashSet<u32> {
    op_ids(ops, |op| match op {
        AlterOp::ClearSortedCol { id } => Some(*id),
        _ => None,
    })
}

pub(super) fn set_grouped_ids(ops: &[AlterOp]) -> HashSet<u32> {
    op_ids(ops, |op| match op {
        AlterOp::SetGrouped { id } => Some(*id),
        _ => None,
    })
}

pub(super) fn clear_grouped_ids(ops: &[AlterOp]) -> HashSet<u32> {
    op_ids(ops, |op| match op {
        AlterOp::ClearGrouped { id } => Some(*id),
        _ => None,
    })
}

/// USING expressions planned once per ALTER (per basis schema):
/// final column id → planned expression.
pub(super) fn build_using_plans(
    planner: &crate::Engine,
    old_schema: &[ColumnDef],
    ops: &[AlterOp],
) -> Result<HashMap<u32, crate::sql::expr::Expr>> {
    let mut plans = HashMap::new();
    for op in ops {
        if let AlterOp::RetypeColumn {
            id,
            using_sql: Some(text),
        } = op
        {
            let expr = crate::sql::plan::plan_alter_using_sql(planner, old_schema, text)?;
            plans.insert(*id, expr);
        }
    }
    Ok(plans)
}

/// whether a fill expression is constant for
/// the whole ALTER statement — no column references, no aggregates,
/// windows or subqueries, and no per-row volatile functions. The
/// statement-stable volatiles `now()` / `statement_timestamp()` read
/// the chunk `now_ns`, so they are constant here; `random()`,
/// `clock_timestamp()`, `nextval()`, … are not. Statement-constant
/// fills (the common `DEFAULT TIMESTAMP '...'` into a timestamptz
/// column that deliberately keeps as an expression default so
/// the *inserting* session's zone applies to future rows) evaluate
/// ONCE with the ALTER statement's zone/now and repeat the bytes —
/// pristine main's `Fill` shape — instead of re-reading every old
/// column and re-evaluating per chunk. GENERATED expressions over
/// columns return false and keep the per-row path.
pub(super) fn fill_expr_statement_constant(expr: &crate::sql::expr::Expr) -> bool {
    use crate::sql::expr::Expr;
    if !crate::sql::constraints::distinct_column_exprs(expr).is_empty() {
        return false;
    }
    let mut stack: Vec<&Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            Expr::Function { name, args, .. } => {
                if crate::sql::plan::is_volatile_function(name)
                    && !matches!(
                        name.to_ascii_lowercase().as_str(),
                        "now" | "statement_timestamp"
                    )
                {
                    return false;
                }
                stack.extend(args.iter());
            }
            Expr::Literal(_) | Expr::Default => {}
            Expr::Column { .. }
            | Expr::Aggregate { .. }
            | Expr::Window { .. }
            | Expr::ScalarSubquery { .. }
            | Expr::InSubquery { .. }
            | Expr::AnyAllSubquery { .. }
            | Expr::Exists { .. } => return false,
            Expr::Unary { expr, .. }
            | Expr::IsNull { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::Extract { expr, .. } => stack.push(expr),
            Expr::Binary { left, right, .. } | Expr::IsDistinctFrom { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::InList { expr, list, .. } => {
                stack.push(expr);
                stack.extend(list.iter());
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                stack.push(expr);
                stack.push(low);
                stack.push(high);
            }
            Expr::Like { expr, pattern, .. } => {
                stack.push(expr);
                stack.push(pattern);
            }
            Expr::Case {
                operand,
                whens,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    stack.push(op);
                }
                for (cond, val) in whens {
                    stack.push(cond);
                    stack.push(val);
                }
                if let Some(els) = else_result {
                    stack.push(els);
                }
            }
            Expr::StrictNull { args, body, .. } => {
                for a in args {
                    stack.push(a);
                }
                stack.push(body);
            }
        }
    }
    true
}

/// leader-resolved literal text for a statement-constant
/// temporal ADD COLUMN fill (see [`fill_expr_statement_constant`]).
/// The ALTER op ships this text instead of the original expression,
/// so a follower replaying the record materialises the SAME stored
/// ns the leader filled — follower apply runs on threads whose
/// session zone/now differ from the leader's, and re-evaluating
/// `TIMESTAMP '...'` / `now()` there produced different instants
/// (measured: leader 16:00Z vs follower 12:00Z for a New York
/// fill). The schema default for FUTURE inserts keeps the original
/// expression text (registered separately in plan.rs), so per-session
/// zone semantics for later inserts are unchanged. Returns `None`
/// for non-temporal defs, non-constant fills, evaluation errors and
/// out-of-range instants — callers keep the original expression.
pub(crate) fn resolved_temporal_fill_literal(
    def: &ColumnDef,
    expr_text: &str,
    planner: &crate::Engine,
    dict: &SymSnapshot,
    now_ns: i64,
) -> Option<String> {
    if def.ty != ColumnType::Timestamp {
        return None;
    }
    let planned = crate::sql::constraints::plan_default_expr(planner, expr_text).ok()?;
    if !fill_expr_statement_constant(&planned) {
        return None;
    }
    let chunk = ChunkView {
        base_row: 0,
        deleted: None,
        slices: Vec::new(),
        len: 1,
        dict,
        now_ns,
    };
    let vec = eval_expr(&planned, &chunk).ok()?;
    let v = vec.get_value(0, dict);
    let raw = RawScalar::from_value_typed(&v, planned.ty());
    let mut col = empty_column_for_def(def);
    push_typed(&mut col, def, &raw).ok()?;
    let ColumnData::Timestamp(vals) = col else {
        return None;
    };
    let ns = vals[0];
    if ns == crate::types::TIMESTAMP_NULL {
        return Some("NULL".to_string());
    }
    // Only in-range years round-trip through the text renderers.
    crate::sql::value::date_of_timestamp_ns(ns).ok()?;
    if def.is_timestamptz() {
        Some(format!(
            "TIMESTAMPTZ '{}+00'",
            crate::sql::value::format_timestamp_ns_precision(ns, 9)
        ))
    } else if def.is_date() {
        Some(format!("DATE '{}'", crate::sql::value::format_date_ns(ns)))
    } else if def.is_time() {
        let tod =
            crate::sql::value::format_timestamp_ns_precision(ns.rem_euclid(86_400_000_000_000), 9);
        let time = tod.split(' ').nth(1)?;
        Some(format!("TIME '{time}'"))
    } else {
        Some(format!(
            "TIMESTAMP '{}'",
            crate::sql::value::format_timestamp_ns_precision(ns, 9)
        ))
    }
}

/// Per-row fill expressions for ADD COLUMN with a volatile DEFAULT or
/// a GENERATED ALWAYS AS (...) STORED clause, planned once per ALTER
/// over the pre-ALTER schema.
pub(super) fn build_fill_plans(
    planner: &crate::Engine,
    old_schema: &[ColumnDef],
    ops: &[AlterOp],
) -> Result<HashMap<u32, crate::sql::expr::Expr>> {
    let mut plans = HashMap::new();
    for op in ops {
        match op {
            AlterOp::AddColumnExprDefault { id, expr } => {
                plans.insert(
                    *id,
                    crate::sql::constraints::plan_default_expr(planner, expr)?,
                );
            }
            AlterOp::AddColumnGenerated { id, expr } => {
                let ast = crate::sql::plan::parse_alter_using_text(expr)?;
                plans.insert(
                    *id,
                    crate::sql::plan::plan_generated_expr(planner, old_schema, &ast)?,
                );
            }
            _ => {}
        }
    }
    Ok(plans)
}

/// Whether a retype `USING` expression reads column `target`.
/// Plans the expression against the basis schema and checks the
/// referenced column indexes (precise); if planning fails, falls
/// back to a case-insensitive identifier-token scan (the build
/// path surfaces the planning error itself afterwards).
pub(super) fn using_sql_references_column(
    planner: &crate::Engine,
    basis_schema: &[ColumnDef],
    text: &str,
    target: &ColumnDef,
) -> bool {
    match crate::sql::plan::plan_alter_using_sql(planner, basis_schema, text) {
        Ok(expr) => {
            let mut cols = std::collections::BTreeSet::new();
            expr.collect_columns(&mut cols);
            cols.iter()
                .any(|&idx| basis_schema.get(idx).is_some_and(|d| d.id == target.id))
        }
        Err(_) => sql_text_references_identifier(text, &target.name),
    }
}

/// Case-insensitive whole-identifier scan of `text` for `name`
/// (fallback when a USING expression cannot be planned here).
fn sql_text_references_identifier(text: &str, name: &str) -> bool {
    let mut token = String::new();
    let flush = |token: &mut String| -> bool {
        let hit = token.eq_ignore_ascii_case(name);
        token.clear();
        hit
    };
    for ch in text.chars() {
        if ch.is_alphanumeric() || ch == '_' {
            token.push(ch);
        } else if flush(&mut token) {
            return true;
        }
    }
    flush(&mut token)
}

#[cfg(test)]
mod fill_constant_tests {
    use super::super::*;
    use crate::sql::expr::Expr;
    use crate::sql::value::Value;

    fn func(name: &str, args: Vec<Expr>) -> Expr {
        Expr::Function {
            name: name.to_string(),
            args,
            ty: crate::sql::value::SqlType::Timestamp,
        }
    }

    /// only statement-constant fills may take the
    /// evaluate-once path; generated/per-row expressions must not.
    #[test]
    fn fill_expr_statement_constant_classification() {
        let lit = Expr::Literal(Value::Timestamp(1_717_000_000_000_000_000));
        assert!(fill_expr_statement_constant(&lit));
        assert!(fill_expr_statement_constant(&func("now", vec![])));
        assert!(fill_expr_statement_constant(&func(
            "statement_timestamp",
            vec![]
        )));
        assert!(!fill_expr_statement_constant(&func("random", vec![])));
        assert!(!fill_expr_statement_constant(&func(
            "clock_timestamp",
            vec![]
        )));
        assert!(!fill_expr_statement_constant(&func(
            "nextval",
            vec![Expr::Literal(Value::Text("s".to_string())),]
        )));
        let col = Expr::Column {
            idx: 0,
            name: "x".to_string(),
            ty: crate::sql::value::SqlType::Timestamp,
        };
        assert!(!fill_expr_statement_constant(&col));
        // Volatile nested under a cast/arithmetic still disqualifies:
        // walkers that only peek at the top node would wrongly pass.
        let nested = Expr::Cast {
            expr: Box::new(func("random", vec![])),
            target: crate::sql::value::SqlType::Timestamp,
        };
        assert!(!fill_expr_statement_constant(&nested));
    }
}
