use super::*;

// ---------------------------------------------------------------------------
// Virtual catalogs
// ---------------------------------------------------------------------------

/// Names of virtual tables (also the registered bare aliases).
pub(super) const VIRTUAL_NAMES: &[&str] = &[
    "pg_namespace",
    "pg_class",
    "pg_attribute",
    "pg_type",
    "pg_database",
    "pg_roles",
    "pg_user",
    "pg_settings",
    "pg_proc",
    "pg_index",
    "pg_constraint",
    "pg_description",
    "pg_attrdef",
    "pg_am",
    "pg_tablespace",
    "pg_tables",
    "pg_extension",
    "pg_views",
    "pg_indexes",
    "pg_matviews",
    "pg_trigger",
    "pg_rewrite",
    "pg_policy",
    "pg_inherits",
    "pg_statistic_ext",
    "pg_publication",
    "pg_publication_rel",
    "tables",
    "columns",
    "schemata",
    // Appended after the information-schema aliases so existing
    // virtual oids (100000 + index) stay stable.
    "pg_operator",
    "pg_cast",
    "pg_language",
    "pg_collation",
    "pg_conversion",
    "pg_aggregate",
    "pg_ts_config",
    "pg_ts_dict",
    "pg_ts_parser",
    "pg_ts_template",
    "pg_foreign_data_wrapper",
    "pg_foreign_server",
    "pg_user_mapping",
    "pg_event_trigger",
    "pg_subscription",
    "pg_largeobject_metadata",
    "pg_foreign_table",
    "pg_db_role_setting",
    "pg_opclass",
    "pg_opfamily",
    // Follow-up #3: remaining describeOneTableDetails stages.
    "pg_statistic_ext_data",
    "pg_publication_namespace",
    "pg_depend",
    // Follow-up #4: system views psql references (empty stubs).
    "pg_shadow",
    "pg_group",
    "pg_policies",
    "pg_rules",
    "pg_user_mappings",
    // Phase 5a: replication status view (appended last; oid stable).
    "esuyo_replication",
    // Client-introspection views. The first six are populated from
    // engine metadata by `build_compat_views`; the rest are truthful
    // empty views where the engine has no corresponding concept.
    "table_constraints",
    "key_column_usage",
    "constraint_column_usage",
    "referential_constraints",
    "views",
    "pg_stat_activity",
    // Appended together so the oids of the names above stay stable.
    "sequences",
    "statistics",
    "routines",
    "parameters",
    "pg_stat_database",
    "pg_stat_user_tables",
    "pg_stat_statements",
    "pg_locks",
    "esuyo_table_info",
    // Internal: key-ordinal rows backing LATERAL unnest(indkey/conkey)
    // reflection queries (appended last so all other oids stay stable).
    "_key_columns",
    // information_schema privilege views (appended after _key_columns
    // so all earlier oids stay stable).
    "role_table_grants",
    "table_privileges",
    "role_column_grants",
    "column_privileges",
    // Secondary-index statistics (appended after `_key_columns` so
    // every oid above stays stable).
    "pg_stat_user_indexes",
    // pg_dump reads security labels from this view; we have none to emit
    // (appended last so every oid above stays stable).
    "pg_seclabels",
    // information_schema constraint/trigger views. The
    // CHECK-constraints view is populated on main (declared CHECK
    // constraints); appended last so every oid above stays stable.
    "check_constraints",
    "triggers",
    // Storage-tier placement (appended last; oid-stable).
    "pg_tier_partitions",
];

/// Whether `name` is a virtual catalog/view relation (legacy list or
/// any generated PG16 catalog).
pub(crate) fn is_virtual_name(name: &str) -> bool {
    VIRTUAL_NAMES.contains(&name) || CATALOG_NAMES.contains(&name)
}

/// Whether a statement's every FROM relation is a virtual catalog /
/// information_schema view or a table function (recursing through derived
/// tables, subqueries and CTEs). Metadata-only degradations in
/// `rewrite_expr` are gated on this so an ordinary user query keeps the
/// exact Unsupported error it produced before those rewrites existed.
/// A statement with no FROM relations is NOT catalog-only.
pub(super) fn statement_is_catalog_only(stmt: &sast::Statement) -> bool {
    match stmt {
        sast::Statement::Query(q) => query_is_catalog_only(q),
        _ => false,
    }
}

fn query_is_catalog_only(q: &sast::Query) -> bool {
    if let Some(with) = &q.with {
        if !with
            .cte_tables
            .iter()
            .all(|c| query_is_catalog_only(&c.query))
        {
            return false;
        }
    }
    set_expr_is_catalog_only(&q.body)
}

fn set_expr_is_catalog_only(body: &sast::SetExpr) -> bool {
    match body {
        sast::SetExpr::Select(sel) => {
            !sel.from.is_empty() && sel.from.iter().all(twj_is_catalog_only)
        }
        sast::SetExpr::Query(q) => query_is_catalog_only(q),
        sast::SetExpr::SetOperation { left, right, .. } => {
            // A VALUES arm (psql `\d` ends `UNION ALL VALUES ('<oid>')`)
            // carries only literals; it neither qualifies nor
            // disqualifies the statement.
            set_expr_arm_is_catalog_only(left) && set_expr_arm_is_catalog_only(right)
        }
        _ => false,
    }
}

fn set_expr_arm_is_catalog_only(body: &sast::SetExpr) -> bool {
    matches!(body, sast::SetExpr::Values(_)) || set_expr_is_catalog_only(body)
}

fn twj_is_catalog_only(tfj: &sast::TableWithJoins) -> bool {
    tf_is_catalog_only(&tfj.relation) && tfj.joins.iter().all(|j| tf_is_catalog_only(&j.relation))
}

fn tf_is_catalog_only(tf: &sast::TableFactor) -> bool {
    match tf {
        // `args: Some(..)` is a table function written in table
        // position (`generate_series(1, 2) pos(n)` parses as Table
        // with args, not TableFunction).
        sast::TableFactor::Table { name, args, .. } => {
            args.is_some() || is_virtual_name(&object_name_last_lower(name))
        }
        sast::TableFactor::TableFunction { .. }
        | sast::TableFactor::Function { .. }
        | sast::TableFactor::UNNEST { .. } => true,
        sast::TableFactor::Derived { subquery, .. } => query_is_catalog_only(subquery),
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => twj_is_catalog_only(table_with_joins),
        _ => false,
    }
}

/// `query_is_catalog_only`, plus subqueries with no FROM relations at
/// all (`ARRAY(SELECT 1)`, `ARRAY(SELECT 'x' WHERE...)`) count as
/// catalog-only: they name no relation, so erasing them cannot hide
/// a user-table read (nested expression subqueries naming user
/// tables are caught separately by the caller's text scan).
pub(super) fn query_is_catalog_only_or_no_from(q: &sast::Query) -> bool {
    if query_is_catalog_only(q) {
        return true;
    }
    if let Some(with) = &q.with {
        if !with
            .cte_tables
            .iter()
            .all(|c| query_is_catalog_only_or_no_from(&c.query))
        {
            return false;
        }
    }
    set_expr_is_catalog_only_or_no_from(&q.body)
}

fn set_expr_is_catalog_only_or_no_from(body: &sast::SetExpr) -> bool {
    match body {
        sast::SetExpr::Select(sel) => {
            sel.from.is_empty() || sel.from.iter().all(twj_is_catalog_only)
        }
        sast::SetExpr::Values(_) => true,
        sast::SetExpr::Query(q) => query_is_catalog_only_or_no_from(q),
        sast::SetExpr::SetOperation { left, right, .. } => {
            set_expr_is_catalog_only_or_no_from(left) && set_expr_is_catalog_only_or_no_from(right)
        }
        _ => false,
    }
}

/// Names (lowercased) of CTEs defined anywhere in the statement whose
/// bodies reach a user table — directly or transitively through other
/// CTEs. Only structural WITH clauses are collected (see
/// collect_cte_defs_query for why expressions are not walked). Recursive
/// CTEs reference themselves in FROM, so they never qualify as
/// catalog-only and are always tainted (conservative). Used by the
/// ARRAY-subquery gate (R8-2) so a subquery over (or shadowing a
/// virtual name with) a tainted CTE is never erased to NULL.
pub(super) fn tainted_cte_names(
    engine: &crate::Engine,
    stmt: &sast::Statement,
) -> std::collections::HashSet<String> {
    let mut defs: Vec<(String, sast::Query)> = Vec::new();
    match stmt {
        sast::Statement::Query(q) => collect_cte_defs_query(q, &mut defs),
        sast::Statement::Insert(ins) => {
            if let Some(src) = &ins.source {
                collect_cte_defs_query(src, &mut defs);
            }
        }
        _ => {}
    }
    let mut tainted: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (name, body) in &defs {
        let text_user_table = super::super::roles::extract_from_tables(&body.to_string())
            .iter()
            .any(|t| {
                !is_virtual_name(&t.to_ascii_lowercase())
                    && (engine.table_exists(t) || engine.view_exists(t))
            });
        if text_user_table || !query_is_catalog_only_or_no_from(body) {
            tainted.insert(name.clone());
        }
    }
    // Transitive: a CTE over a tainted CTE is tainted.
    loop {
        let mut changed = false;
        for (name, body) in &defs {
            if tainted.contains(name) {
                continue;
            }
            if super::super::roles::extract_from_tables(&body.to_string())
                .iter()
                .any(|t| tainted.contains(&t.to_ascii_lowercase()))
            {
                tainted.insert(name.clone());
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    tainted
}

fn collect_cte_defs_query(q: &sast::Query, out: &mut Vec<(String, sast::Query)>) {
    if let Some(with) = &q.with {
        for cte in &with.cte_tables {
            let name = cte
                .alias
                .name
                .to_string()
                .to_ascii_lowercase()
                .trim_matches('"')
                .to_string();
            out.push((name, (*cte.query).clone()));
            collect_cte_defs_query(&cte.query, out);
        }
    }
    collect_cte_defs_set_expr(&q.body, out);
    // R9 speed fix: deliberately NO walk over this query's
    // expressions. The R8 version called walk_query_read over every
    // expression of every statement just to find WITH clauses inside
    // expression subqueries — a second full AST walk per statement
    // (measured +31.6% on multi-row INSERT... VALUES, scaling with
    // the number of value expressions). CTEs defined inside an
    // expression subquery cannot be referenced from outside it, and
    // inside it the ARRAY gate's own checks apply: the subquery-local
    // AST check (query_is_catalog_only_or_no_from recurses into the
    // subquery's own WITH bodies) plus the gate's text scan over the
    // subquery. Taint is therefore collected only from structural
    // WITH clauses (query/CTE bodies, set-operation arms, FROM
    // derived tables), which is exactly the set of CTE names an
    // ARRAY subquery in this statement can reference by name. For
    // statements without WITH (plain INSERT... VALUES, simple
    // SELECT/UPDATE/DELETE) this costs one structural pass over the
    // FROM tree and collects nothing — no expression visits at all.
}

fn collect_cte_defs_set_expr(body: &sast::SetExpr, out: &mut Vec<(String, sast::Query)>) {
    match body {
        sast::SetExpr::Select(sel) => {
            for tfj in &sel.from {
                collect_cte_defs_twj(tfj, out);
            }
        }
        sast::SetExpr::Query(q) => collect_cte_defs_query(q, out),
        sast::SetExpr::SetOperation { left, right, .. } => {
            collect_cte_defs_set_expr(left, out);
            collect_cte_defs_set_expr(right, out);
        }
        _ => {}
    }
}

fn collect_cte_defs_twj(tfj: &sast::TableWithJoins, out: &mut Vec<(String, sast::Query)>) {
    collect_cte_defs_tf(&tfj.relation, out);
    for j in &tfj.joins {
        collect_cte_defs_tf(&j.relation, out);
    }
}

fn collect_cte_defs_tf(tf: &sast::TableFactor, out: &mut Vec<(String, sast::Query)>) {
    match tf {
        sast::TableFactor::Derived { subquery, .. } => collect_cte_defs_query(subquery, out),
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => collect_cte_defs_twj(table_with_joins, out),
        _ => {}
    }
}

/// All virtual relation names: the legacy list first (preserving the
/// historical `100000 + index` oids), then generated PG16 catalogs not
/// already listed.
pub(super) fn all_virtual_names() -> Vec<&'static str> {
    let mut out: Vec<&'static str> = VIRTUAL_NAMES.to_vec();
    for name in CATALOG_NAMES {
        if !out.contains(name) {
            out.push(name);
        }
    }
    out
}

/// Engine column schema for a PG16 catalog, generated from the
/// upstream headers (`super::pg_catalog_schema`), plus any legacy
/// extra columns in [`catalog_extra_columns`].
pub(super) fn generated_catalog_schema(name: &str) -> Option<Vec<ColumnDef>> {
    let cols = CATALOG_COLUMNS.iter().find(|(t, _)| *t == name)?.1;
    let mut out: Vec<ColumnDef> = cols
        .iter()
        .map(|(n, ty)| {
            col(
                n,
                match *ty {
                    "Bool" => ColumnType::Bool,
                    "Long" => ColumnType::Long,
                    "Float" => ColumnType::Float,
                    "Timestamp" => ColumnType::Timestamp,
                    _ => ColumnType::Symbol,
                },
            )
        })
        .collect();
    for (n, ty) in catalog_extra_columns(name) {
        if !out.iter().any(|c| c.name == n) {
            out.push(col(n, ty));
        }
    }
    // `pg_index.indkey` is int2vector in PG: carry the
    // declared-symbol typmod so planning/`pg_typeof(indkey)` see it.
    if name == "pg_index" {
        for c in out.iter_mut() {
            if c.name == "indkey" {
                c.typmod = crate::types::SYMBOL_INT2VECTOR_TYPMOD;
            }
        }
    }
    Some(out)
}

/// Legacy columns retained on top of the generated PG16 header schema
/// (appended at the end, matched by name when rows are reordered).
/// Add entries here when a query needs a column the PG16.16 header
/// does not have.
fn catalog_extra_columns(name: &str) -> Vec<(&'static str, ColumnType)> {
    match name {
        // `pronargtypes` was removed from the PG16 pg_proc header
        // but psql `\df` (and older clients) still select it
        // (review N14); the hand-written virtual pg_proc schema
        // already carries it, so planning must agree.
        "pg_proc" => vec![("pronargtypes", ColumnType::Symbol)],
        _ => Vec::new(),
    }
}

pub(super) fn txt(s: &str) -> Value {
    Value::Text(s.to_string())
}

/// Session-derived strings (notably `pg_stat_activity.query`) can contain
/// newlines — psql's meta-command SQL is multi-line. Flatten line breaks
/// to spaces for catalog display: the statement text stays visible to
/// clients, just whitespace-normalised. (Stored text columns have been
/// able to hold newlines since disk format v5; this normalisation is a
/// display choice for the catalog view, kept stable for clients.)
fn session_txt(s: &str) -> Value {
    if s.contains('\n') || s.contains('\r') {
        txt(&s.replace(['\n', '\r'], " "))
    } else {
        txt(s)
    }
}

/// SQL literal rendering of a column default for
/// `pg_attribute.attmissingval` / `information_schema.columns
///.column_default` (design §4.9): booleans bare, numbers bare
/// (float specials quoted, as PG renders them), symbols and
/// timestamps single-quoted (embedded quotes doubled).
pub(super) fn render_column_default(default: &ColumnDefault) -> String {
    match default {
        ColumnDefault::Bool(b) => {
            if *b {
                "true".to_string()
            } else {
                "false".to_string()
            }
        }
        ColumnDefault::Short(n) => n.to_string(),
        ColumnDefault::Int(n) => n.to_string(),
        ColumnDefault::Long(n) => n.to_string(),
        ColumnDefault::Real(f) => {
            let s = format_float(*f as f64);
            if s == "Infinity" || s == "-Infinity" || s == "NaN" {
                format!("'{s}'")
            } else {
                s
            }
        }
        ColumnDefault::Float(f) => {
            let s = format_float(*f);
            if s == "Infinity" || s == "-Infinity" || s == "NaN" {
                format!("'{s}'")
            } else {
                s
            }
        }
        ColumnDefault::Numeric(d) => {
            let s = d.to_display_string();
            if s == "Infinity" || s == "-Infinity" || s == "NaN" {
                format!("'{s}'")
            } else {
                s
            }
        }
        ColumnDefault::Symbol(s) => format!("'{}'", s.replace('\'', "''")),
        ColumnDefault::Timestamp(ns) => format!("'{}'", format_timestamp_ns(*ns)),
        ColumnDefault::Uuid(u) => format!("'{}'::uuid", u),
        ColumnDefault::NextVal(id) => format!("nextval('sequence_{id}')"),
    }
}

/// Schemas of the small client-introspection views. Kept in one place so
/// `build_virtual_defs` (execution) and `virtual_schema` (Describe) report
/// exactly the same columns/types. All are truthfully empty: another
/// worker owns PRIMARY KEY and view catalog contents, so no constraint
/// or view is invented here.
pub(super) fn compat_view_schema(name: &str) -> Option<Vec<ColumnDef>> {
    let s = |names: &[(&str, ColumnType)]| {
        Some(
            names
                .iter()
                .map(|(n, t)| col(n, *t))
                .collect::<Vec<ColumnDef>>(),
        )
    };
    let text = ColumnType::Symbol;
    let long = ColumnType::Long;
    match name {
        "pg_seclabels" => s(&[
            ("label", text),
            ("provider", text),
            ("classoid", long),
            ("objoid", long),
            ("objsubid", long),
        ]),
        "table_constraints" => s(&[
            ("constraint_catalog", text),
            ("constraint_schema", text),
            ("constraint_name", text),
            ("table_catalog", text),
            ("table_schema", text),
            ("table_name", text),
            ("constraint_type", text),
            ("is_deferrable", text),
            ("initially_deferred", text),
            ("enforced", text),
        ]),
        "check_constraints" => s(&[
            ("constraint_catalog", text),
            ("constraint_schema", text),
            ("constraint_name", text),
            ("check_clause", text),
        ]),
        "key_column_usage" => s(&[
            ("constraint_catalog", text),
            ("constraint_schema", text),
            ("constraint_name", text),
            ("table_catalog", text),
            ("table_schema", text),
            ("table_name", text),
            ("column_name", text),
            ("ordinal_position", long),
            ("position_in_unique_constraint", long),
        ]),
        "constraint_column_usage" => s(&[
            ("table_catalog", text),
            ("table_schema", text),
            ("table_name", text),
            ("column_name", text),
            ("constraint_catalog", text),
            ("constraint_schema", text),
            ("constraint_name", text),
        ]),
        "referential_constraints" => s(&[
            ("constraint_catalog", text),
            ("constraint_schema", text),
            ("constraint_name", text),
            ("unique_constraint_catalog", text),
            ("unique_constraint_schema", text),
            ("unique_constraint_name", text),
            ("match_option", text),
            ("update_rule", text),
            ("delete_rule", text),
        ]),
        "role_table_grants" | "table_privileges" => s(&[
            ("grantor", text),
            ("grantee", text),
            ("table_catalog", text),
            ("table_schema", text),
            ("table_name", text),
            ("privilege_type", text),
            ("is_grantable", text),
        ]),
        "role_column_grants" | "column_privileges" => s(&[
            ("grantor", text),
            ("grantee", text),
            ("table_catalog", text),
            ("table_schema", text),
            ("table_name", text),
            ("column_name", text),
            ("privilege_type", text),
            ("is_grantable", text),
        ]),
        "views" => s(&[
            ("table_catalog", text),
            ("table_schema", text),
            ("table_name", text),
            ("view_definition", text),
            ("check_option", text),
            ("is_updatable", text),
            ("is_insertable_into", text),
            ("is_trigger_updatable", text),
            ("is_trigger_deletable", text),
            ("is_trigger_insertable_into", text),
        ]),
        "pg_stat_activity" => s(&[
            ("datid", long),
            ("datname", text),
            ("pid", long),
            ("usesysid", long),
            ("usename", text),
            ("application_name", text),
            ("client_addr", text),
            ("client_hostname", text),
            ("client_port", long),
            ("backend_start", ColumnType::Timestamp),
            ("xact_start", ColumnType::Timestamp),
            ("query_start", ColumnType::Timestamp),
            ("state_change", ColumnType::Timestamp),
            ("wait_event_type", text),
            ("wait_event", text),
            ("state", text),
            ("backend_xid", long),
            ("backend_xmin", long),
            ("query", text),
            ("backend_type", text),
        ]),
        "sequences" => s(&[
            ("sequence_catalog", text),
            ("sequence_schema", text),
            ("sequence_name", text),
            ("data_type", text),
            ("numeric_precision", long),
            ("numeric_precision_radix", long),
            ("numeric_scale", long),
            ("start_value", text),
            ("minimum_value", text),
            ("maximum_value", text),
            ("increment", text),
            ("cycle_option", text),
        ]),
        // PostgreSQL has no `information_schema.statistics`; this is the
        // pg_stats-shaped column-statistics view. Empty until ANALYZE
        // statistics exist (this engine collects none).
        "statistics" => s(&[
            ("schemaname", text),
            ("tablename", text),
            ("attname", text),
            ("inherited", text),
            ("null_frac", ColumnType::Float),
            ("avg_width", long),
            ("n_distinct", ColumnType::Float),
            ("correlation", ColumnType::Float),
        ]),
        "routines" => s(&[
            ("routine_catalog", text),
            ("routine_schema", text),
            ("routine_name", text),
            ("routine_type", text),
            ("data_type", text),
            ("routine_definition", text),
            ("is_deterministic", text),
            ("external_language", text),
        ]),
        "parameters" => s(&[
            ("specific_catalog", text),
            ("specific_schema", text),
            ("specific_name", text),
            ("routine_catalog", text),
            ("routine_schema", text),
            ("routine_name", text),
            ("ordinal_position", long),
            ("parameter_mode", text),
            ("data_type", text),
            // Review M4: PG's column clients select by name.
            ("parameter_name", text),
            ("is_result", text),
        ]),
        "triggers" => s(&[
            ("trigger_catalog", text),
            ("trigger_schema", text),
            ("trigger_name", text),
            ("event_manipulation", text),
            ("event_object_catalog", text),
            ("event_object_schema", text),
            ("event_object_table", text),
            ("action_order", long),
            ("action_condition", text),
            ("action_statement", text),
            ("action_orientation", text),
            ("action_timing", text),
            ("action_reference_old_table", text),
            ("action_reference_new_table", text),
            ("action_when", text),
        ]),
        "pg_stat_database" => s(&[
            ("datid", long),
            ("datname", text),
            ("numbackends", long),
            ("xact_commit", long),
            ("xact_rollback", long),
            ("tup_returned", long),
            ("tup_fetched", long),
            ("tup_inserted", long),
            ("tup_updated", long),
            ("tup_deleted", long),
            ("temp_files", long),
            ("temp_bytes", long),
            ("deadlocks", long),
            ("stats_reset", ColumnType::Timestamp),
        ]),
        "pg_stat_user_tables" => s(&[
            ("relid", long),
            ("schemaname", text),
            ("relname", text),
            ("seq_scan", long),
            ("seq_tup_read", long),
            ("idx_scan", long),
            ("idx_tup_fetch", long),
            ("n_tup_ins", long),
            ("n_tup_upd", long),
            ("n_tup_del", long),
            ("n_tup_hot_upd", long),
            ("n_live_tup", long),
            ("n_dead_tup", long),
            ("last_vacuum", ColumnType::Timestamp),
            ("last_autovacuum", ColumnType::Timestamp),
            ("last_analyze", ColumnType::Timestamp),
            ("last_autoanalyze", ColumnType::Timestamp),
            ("vacuum_count", long),
            ("autovacuum_count", long),
            ("analyze_count", long),
            ("autoanalyze_count", long),
        ]),
        "pg_stat_user_indexes" => s(&[
            ("relid", long),
            ("indexrelid", long),
            ("schemaname", text),
            ("relname", text),
            ("indexrelname", text),
            ("idx_scan", long),
            ("idx_tup_read", long),
            ("idx_tup_fetch", long),
        ]),
        "pg_stat_statements" => s(&[
            ("userid", long),
            ("dbid", long),
            ("queryid", long),
            // Statement *kind*, never raw SQL text: the metrics registry
            // deliberately retains no SQL (operability.md privacy rule).
            ("query", text),
            ("calls", long),
            ("total_exec_time", ColumnType::Float),
            ("min_exec_time", ColumnType::Float),
            ("max_exec_time", ColumnType::Float),
            ("mean_exec_time", ColumnType::Float),
            ("rows", long),
        ]),
        "pg_locks" => s(&[
            ("locktype", text),
            ("database", long),
            ("relation", long),
            ("page", long),
            ("tuple", long),
            ("virtualxid", text),
            ("transactionid", long),
            ("classid", long),
            ("objid", long),
            ("objsubid", long),
            ("virtualtransaction", text),
            ("pid", long),
            ("mode", text),
            ("granted", ColumnType::Bool),
            ("fastpath", ColumnType::Bool),
            ("waitstart", ColumnType::Timestamp),
        ]),
        "esuyo_table_info" => s(&[
            ("table_name", text),
            ("designated_timestamp", text),
            ("cluster_by", text),
            ("row_count", long),
            ("partition_count", long),
            ("schema_version", long),
        ]),
        "pg_tier_partitions" => s(&[
            ("partition", text),
            ("tier", text),
            ("bytes", long),
            ("rows", long),
        ]),
        _ => None,
    }
}

/// Build every client-introspection view from engine metadata.
///
/// Nothing here invents metadata: `table_constraints` etc. are empty when
/// no constraint was declared, `sequences` comes from real SERIAL column
/// defaults, and unavailable statistics stay NULL.
pub(super) fn build_compat_views(engine: &crate::Engine, users: &[UserInfo]) -> Vec<VDef> {
    use super::super::catalog_meta::{self, ConstraintKind, SequenceMeta, TableInfo};
    use super::super::sessions;

    let mut defs: Vec<VDef> = Vec::new();
    let constraints = all_constraints(engine);
    let user_names: std::collections::HashSet<&str> =
        users.iter().map(|u| u.name.as_str()).collect();

    // --- table_constraints ---
    defs.push((
        "table_constraints".into(),
        compat_view_schema("table_constraints").expect("schema"),
        constraints
            .iter()
            .map(|c| {
                vec![
                    txt("esuyo"),
                    txt("public"),
                    txt(&c.name),
                    txt("esuyo"),
                    txt("public"),
                    txt(&c.table),
                    txt(c.kind.info_schema_name()),
                    txt("NO"),
                    txt("NO"),
                    txt("YES"),
                ]
            })
            .collect(),
    ));

    // --- check_constraints ---
    defs.push((
        "check_constraints".into(),
        compat_view_schema("check_constraints").expect("schema"),
        {
            let cat = engine
                .catalog()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut rows: Vec<Vec<Value>> = Vec::new();
            let mut seen: std::collections::HashSet<(String, String)> =
                std::collections::HashSet::new();
            for c in constraints
                .iter()
                .filter(|c| matches!(c.kind, ConstraintKind::Check | ConstraintKind::NotNull))
            {
                let clause = if c.kind == ConstraintKind::NotNull {
                    c.columns
                        .first()
                        .map(|col| format!("{col} IS NOT NULL"))
                        .unwrap_or_default()
                } else {
                    cat.iter()
                        .find(|(n, _)| **n == c.table)
                        .and_then(|(_, h)| {
                            h.enforcement()
                                .checks
                                .iter()
                                .find(|d| d.name == c.name)
                                .map(|d| format!("({})", d.expr_sql))
                        })
                        .unwrap_or_default()
                };
                if !seen.insert((c.name.clone(), clause.clone())) {
                    continue;
                }
                rows.push(vec![
                    txt("esuyo"),
                    txt("public"),
                    txt(&c.name),
                    txt(&clause),
                ]);
            }
            rows
        },
    ));

    // --- key_column_usage ---
    let mut key_rows: Vec<Vec<Value>> = Vec::new();
    for c in &constraints {
        if !matches!(
            c.kind,
            ConstraintKind::PrimaryKey | ConstraintKind::Unique | ConstraintKind::ForeignKey
        ) {
            continue;
        }
        for (i, column) in c.columns.iter().enumerate() {
            key_rows.push(vec![
                txt("esuyo"),
                txt("public"),
                txt(&c.name),
                txt("esuyo"),
                txt("public"),
                txt(&c.table),
                txt(column),
                lng(i as i64 + 1),
                if c.kind == ConstraintKind::ForeignKey {
                    lng(i as i64 + 1)
                } else {
                    nul()
                },
            ]);
        }
    }
    defs.push((
        "key_column_usage".into(),
        compat_view_schema("key_column_usage").expect("schema"),
        key_rows,
    ));

    // --- constraint_column_usage: columns a FOREIGN KEY refers to ---
    let mut ccu_rows: Vec<Vec<Value>> = Vec::new();
    for c in &constraints {
        if c.kind != ConstraintKind::ForeignKey {
            continue;
        }
        if let Some(ref_table) = &c.ref_table {
            for column in &c.ref_columns {
                ccu_rows.push(vec![
                    txt("esuyo"),
                    txt("public"),
                    txt(ref_table),
                    txt(column),
                    txt("esuyo"),
                    txt("public"),
                    txt(&c.name),
                ]);
            }
        }
    }
    defs.push((
        "constraint_column_usage".into(),
        compat_view_schema("constraint_column_usage").expect("schema"),
        ccu_rows,
    ));

    // --- referential_constraints ---
    let unique_name = |table: &str, columns: &[String]| -> Option<String> {
        constraints
            .iter()
            .find(|c| {
                c.table == table
                    && matches!(c.kind, ConstraintKind::PrimaryKey | ConstraintKind::Unique)
                    && c.columns == columns
            })
            .map(|c| c.name.clone())
    };
    let mut rc_rows: Vec<Vec<Value>> = Vec::new();
    for c in &constraints {
        if c.kind != ConstraintKind::ForeignKey {
            continue;
        }
        let referenced = c.ref_table.as_deref().unwrap_or("");
        let unique = unique_name(referenced, &c.ref_columns);
        rc_rows.push(vec![
            txt("esuyo"),
            txt("public"),
            txt(&c.name),
            txt("esuyo"),
            txt("public"),
            match &unique {
                Some(u) => txt(u),
                None => nul(),
            },
            txt("NONE"),
            txt("NO ACTION"),
            txt("NO ACTION"),
        ]);
    }
    defs.push((
        "referential_constraints".into(),
        compat_view_schema("referential_constraints").expect("schema"),
        rc_rows,
    ));

    // --- role_table_grants / table_privileges / column grants ---
    // Rows come from the role catalog; owners implicitly hold every
    // privilege (as in PostgreSQL's information_schema views).
    {
        use super::super::roles;
        let catalog = engine.roles_snapshot();
        let bootstrap = engine.bootstrap_user();
        let display_grantee = |g: &str| -> String {
            if g == roles::PUBLIC_GRANTEE {
                "PUBLIC".to_string()
            } else {
                g.to_string()
            }
        };
        let bit_names: [u8; 7] = [
            roles::PRIV_SELECT,
            roles::PRIV_INSERT,
            roles::PRIV_UPDATE,
            roles::PRIV_DELETE,
            roles::PRIV_TRUNCATE,
            roles::PRIV_REFERENCES,
            roles::PRIV_TRIGGER,
        ];
        let mut rt_rows: Vec<Vec<Value>> = Vec::new();
        let mut tp_rows: Vec<Vec<Value>> = Vec::new();
        let push_table_priv = |grantor: &str,
                               grantee: &str,
                               table: &str,
                               bits: u8,
                               grantable: bool,
                               rt: &mut Vec<Vec<Value>>,
                               tp: &mut Vec<Vec<Value>>| {
            for bit in bit_names {
                if bits & bit != 0 {
                    let row = vec![
                        txt(grantor),
                        txt(&display_grantee(grantee)),
                        txt("esuyo"),
                        txt("public"),
                        txt(table),
                        txt(roles::priv_name(bit)),
                        txt(if grantable { "YES" } else { "NO" }),
                    ];
                    rt.push(row.clone());
                    tp.push(row);
                }
            }
        };
        for (table, owner) in &catalog.owners {
            if table.starts_with("func:") {
                continue;
            }
            push_table_priv(
                owner,
                owner,
                table,
                roles::PRIV_ALL,
                true,
                &mut rt_rows,
                &mut tp_rows,
            );
        }
        // Objects created before roles existed have no owners entry;
        // their implicit owner is the bootstrap user (as in
        // snapshot_has_table_priv), so they still get owner rows.
        for table in user_table_names(engine)
            .into_iter()
            .chain(engine.view_names())
        {
            if !catalog.owners.contains_key(&table) {
                push_table_priv(
                    &bootstrap,
                    &bootstrap,
                    &table,
                    roles::PRIV_ALL,
                    true,
                    &mut rt_rows,
                    &mut tp_rows,
                );
            }
        }
        for ((table, grantee), (bits, grant_option)) in &catalog.table_grants {
            let grantor = catalog
                .owners
                .get(table)
                .map(|o| o.as_str())
                .unwrap_or(bootstrap.as_str());
            push_table_priv(
                grantor,
                grantee,
                table,
                *bits,
                *grant_option,
                &mut rt_rows,
                &mut tp_rows,
            );
        }
        defs.push((
            "role_table_grants".into(),
            compat_view_schema("role_table_grants").expect("schema"),
            rt_rows,
        ));
        defs.push((
            "table_privileges".into(),
            compat_view_schema("table_privileges").expect("schema"),
            tp_rows,
        ));
        let mut rcg_rows: Vec<Vec<Value>> = Vec::new();
        let mut cp_rows: Vec<Vec<Value>> = Vec::new();
        for ((table, column, grantee), (bits, grant_option)) in &catalog.column_grants {
            let grantor = catalog
                .owners
                .get(table)
                .map(|o| o.as_str())
                .unwrap_or(bootstrap.as_str());
            for bit in bit_names {
                if bits & bit != 0 {
                    let row = vec![
                        txt(grantor),
                        txt(&display_grantee(grantee)),
                        txt("esuyo"),
                        txt("public"),
                        txt(table),
                        txt(column),
                        txt(roles::priv_name(bit)),
                        txt(if *grant_option { "YES" } else { "NO" }),
                    ];
                    rcg_rows.push(row.clone());
                    cp_rows.push(row);
                }
            }
        }
        defs.push((
            "role_column_grants".into(),
            compat_view_schema("role_column_grants").expect("schema"),
            rcg_rows,
        ));
        defs.push((
            "column_privileges".into(),
            compat_view_schema("column_privileges").expect("schema"),
            cp_rows,
        ));
    }

    // --- views: CREATE VIEW definitions from the engine ---
    defs.push((
        "views".into(),
        compat_view_schema("views").expect("schema"),
        engine
            .view_names()
            .into_iter()
            .map(|name| {
                let definition = engine.view_query(&name).unwrap_or_default();
                vec![
                    txt("esuyo"),
                    txt("public"),
                    txt(&name),
                    txt(&definition),
                    txt("NONE"),
                    txt("NO"),
                    txt("NO"),
                    txt("NO"),
                    txt("NO"),
                    txt("NO"),
                ]
            })
            .collect(),
    ));

    // --- pg_stat_activity: live pgwire sessions ---
    let activity: Vec<Vec<Value>> = sessions::registry()
        .snapshot()
        .into_iter()
        .map(|s| {
            vec![
                lng(1),
                txt("esuyo"),
                lng(s.pid as i64),
                lng(0),
                session_txt(&s.user),
                session_txt(&s.application_name),
                session_txt(&s.client_addr),
                nul(),
                match s.client_port {
                    Some(p) => lng(p as i64),
                    None => nul(),
                },
                if s.backend_start_ns == 0 {
                    nul()
                } else {
                    Value::Timestamp(s.backend_start_ns)
                },
                nul(), // xact_start not tracked
                if s.query_start_ns == 0 {
                    nul()
                } else {
                    Value::Timestamp(s.query_start_ns)
                },
                if s.state_change_ns == 0 {
                    nul()
                } else {
                    Value::Timestamp(s.state_change_ns)
                },
                nul(),
                nul(),
                session_txt(&s.state),
                nul(),
                nul(),
                session_txt(&s.query),
                txt("client backend"),
            ]
        })
        .collect();
    defs.push((
        "pg_stat_activity".into(),
        compat_view_schema("pg_stat_activity").expect("schema"),
        activity,
    ));

    // --- information_schema.sequences (SERIAL columns) ---
    let seqs: Vec<SequenceMeta> = catalog_meta::gather_sequences(engine);
    let seq_rows: Vec<Vec<Value>> = seqs
        .iter()
        .map(|q| {
            let (prec, min, max) = match q.ty {
                ColumnType::Short => (16, "1", "32767"),
                ColumnType::Int => (32, "1", "2147483647"),
                _ => (64, "1", "9223372036854775807"),
            };
            vec![
                txt("esuyo"),
                txt("public"),
                txt(&q.name),
                txt(catalog_meta::sequence_pg_type(q.ty)),
                lng(prec),
                lng(2),
                lng(0),
                txt("1"),
                txt(min),
                txt(max),
                txt("1"),
                txt("NO"),
            ]
        })
        .collect();
    defs.push((
        "sequences".into(),
        compat_view_schema("sequences").expect("schema"),
        seq_rows,
    ));

    // --- routines / parameters: no user-defined routines ---
    defs.push((
        "routines".into(),
        compat_view_schema("routines").expect("schema"),
        Vec::new(),
    ));
    defs.push((
        "parameters".into(),
        compat_view_schema("parameters").expect("schema"),
        Vec::new(),
    ));

    // --- triggers: no triggers exist in this engine; truthful
    // empty view. (check_constraints rows are built
    // with the declared CHECK constraints above.)
    defs.push((
        "triggers".into(),
        compat_view_schema("triggers").expect("schema"),
        Vec::new(),
    ));

    // --- statistics (pg_stats shape): no ANALYZE data collected ---
    defs.push((
        "statistics".into(),
        compat_view_schema("statistics").expect("schema"),
        Vec::new(),
    ));

    // --- pg_locks: live table-granularity row locks ---
    // One row per held lock (granted) plus one per blocked waiter
    // (not granted). `relation`/`objid` carry the table's catalog
    // oid — the same stable oid `pg_class` reports via
    // `table_oid` (review N6: never 0 for an existing table).
    // tuple/page are NULL because locks are table-granular in
    // this engine (see sql::locks).
    let lock_rows: Vec<Vec<Value>> = engine
        .lock_rows()
        .into_iter()
        .map(|r| {
            let oid = table_oid(engine, &r.table);
            vec![
                txt("tuple"),
                lng(0),
                lng(oid),
                nul(),
                nul(),
                nul(),
                nul(),
                lng(0),
                lng(oid),
                lng(0),
                nul(),
                lng(r.pid as i64),
                txt(r.mode.pg_name()),
                Value::Bool(r.granted),
                Value::Bool(false),
                nul(),
            ]
        })
        .collect();
    defs.push((
        "pg_locks".into(),
        compat_view_schema("pg_locks").expect("schema"),
        lock_rows,
    ));

    // --- pg_stat_user_tables ---
    let totals = catalog_meta::totals_by_table(engine);
    let mut table_rows: Vec<Vec<Value>> = Vec::new();
    for u in users {
        let (ins, upd, del, last_vacuum, vacuum_count) = totals
            .get(&u.name.to_ascii_lowercase())
            .copied()
            .unwrap_or((0, 0, 0, 0, 0));
        table_rows.push(vec![
            lng(u.oid),
            txt("public"),
            txt(&u.name),
            nul(), // seq_scan
            nul(), // seq_tup_read
            nul(), // idx_scan
            nul(), // idx_tup_fetch
            lng(ins as i64),
            lng(upd as i64),
            lng(del as i64),
            nul(),
            lng(u.row_count as i64),
            nul(),
            if last_vacuum == 0 {
                nul()
            } else {
                Value::Timestamp(last_vacuum)
            },
            nul(),
            nul(),
            nul(),
            lng(vacuum_count as i64),
            nul(), // autovacuum_count: not tracked separately
            nul(),
            nul(),
        ]);
    }
    defs.push((
        "pg_stat_user_tables".into(),
        compat_view_schema("pg_stat_user_tables").expect("schema"),
        table_rows,
    ));

    // --- pg_tier_partitions: storage-tier placement (one row per date) ---
    // Same privilege rule as SHOW TIERS: placement statistics are
    // superuser-only once role enforcement applies to a registered
    // session; other identities see an empty view (embedded/default
    // identities keep the historical behaviour).
    let tier_ident = super::super::roles::current_identity();
    let tier_visible = !engine.enforcement_active(&tier_ident) || tier_ident.superuser;
    let tier_rows: Vec<Vec<Value>> = (if tier_visible {
        engine.tier_rows().unwrap_or_default()
    } else {
        Vec::new()
    })
    .into_iter()
    .map(|(partition, tier, bytes, rows)| vec![txt(&partition), txt(&tier), lng(bytes), lng(rows)])
    .collect();
    defs.push((
        "pg_tier_partitions".into(),
        compat_view_schema("pg_tier_partitions").expect("schema"),
        tier_rows,
    ));

    // --- pg_stat_database: engine metrics ---
    let m = engine.metrics_registry().snapshot();
    let commits: u64 = crate::ops::StatementKind::ALL
        .iter()
        .filter(|k| {
            **k != crate::ops::StatementKind::Begin
                && **k != crate::ops::StatementKind::Commit
                && **k != crate::ops::StatementKind::Rollback
        })
        .map(|k| m.statement(*k).0)
        .sum();
    let mut db_upd = 0u64;
    let mut db_del = 0u64;
    for (_, up, de, _, _) in totals.values() {
        db_upd += up;
        db_del += de;
    }
    defs.push((
        "pg_stat_database".into(),
        compat_view_schema("pg_stat_database").expect("schema"),
        vec![vec![
            lng(1),
            txt("esuyo"),
            lng(m.connections_current.max(0)),
            lng(commits as i64),
            lng(m.statement(crate::ops::StatementKind::Rollback).1 as i64),
            nul(),
            nul(),
            lng(m.rows_ingested as i64),
            lng(db_upd as i64),
            lng(db_del as i64),
            nul(),
            nul(),
            lng(0),
            nul(),
        ]],
    ));

    // --- pg_stat_statements-shaped view (kinds, never SQL text) ---
    let mut stat_rows: Vec<Vec<Value>> = Vec::new();
    for (i, kind) in crate::ops::StatementKind::ALL.iter().enumerate() {
        let (ok, err) = m.statement(*kind);
        let calls = ok + err;
        if calls == 0 {
            continue;
        }
        let rows = if *kind == crate::ops::StatementKind::Insert {
            m.rows_ingested
        } else {
            0
        };
        let total = m.latency_sum_secs * 1000.0;
        stat_rows.push(vec![
            lng(0),
            lng(1),
            lng(i as i64 + 1),
            txt(kind.as_str()),
            lng(calls as i64),
            flt(total),
            flt(0.0),
            flt(total),
            flt(total / calls as f64),
            lng(rows as i64),
        ]);
    }
    defs.push((
        "pg_stat_statements".into(),
        compat_view_schema("pg_stat_statements").expect("schema"),
        stat_rows,
    ));

    // --- esuyo_table_info: the designated timestamp / partition column ---
    let infos: Vec<TableInfo> = catalog_meta::gather_table_info(engine)
        .into_iter()
        .filter(|t| user_names.contains(t.table.as_str()))
        .collect();
    defs.push((
        "esuyo_table_info".into(),
        compat_view_schema("esuyo_table_info").expect("schema"),
        infos
            .iter()
            .map(|t| {
                vec![
                    txt(&t.table),
                    match &t.designated_ts {
                        Some(s) => txt(s),
                        None => nul(),
                    },
                    match &t.cluster_by {
                        Some(s) => txt(s),
                        None => nul(),
                    },
                    lng(t.row_count as i64),
                    lng(t.partition_count as i64),
                    lng(t.schema_version as i64),
                ]
            })
            .collect(),
    ));

    defs
}

pub(super) fn virtual_schema(name: &str) -> Vec<ColumnDef> {
    if let Some(schema) = compat_view_schema(name) {
        return schema;
    }
    // PG16 catalogs: generated from the upstream headers.
    if let Some(schema) = generated_catalog_schema(name) {
        return schema;
    }
    // Views / information-schema relations and legacy fallbacks
    // (column lists mirroring build_virtual_defs for pg_class rows).
    match name {
        "pg_namespace" => vec![
            col("oid", ColumnType::Long),
            col("nspname", ColumnType::Symbol),
            col("nspowner", ColumnType::Long),
            col("nspacl", ColumnType::Symbol),
        ],
        "pg_class" => vec![
            col("oid", ColumnType::Long),
            col("relname", ColumnType::Symbol),
            col("relnamespace", ColumnType::Long),
            col("reltype", ColumnType::Long),
            col("reloftype", ColumnType::Long),
            col("relowner", ColumnType::Long),
            col("relam", ColumnType::Long),
            col("relfilenode", ColumnType::Long),
            col("reltablespace", ColumnType::Long),
            col("relpages", ColumnType::Long),
            col("reltuples", ColumnType::Float),
            col("relallvisible", ColumnType::Long),
            col("relallfrozen", ColumnType::Long),
            col("reltoastrelid", ColumnType::Long),
            col("relhasindex", ColumnType::Bool),
            col("relisshared", ColumnType::Bool),
            col("relpersistence", ColumnType::Symbol),
            col("relkind", ColumnType::Symbol),
            col("relnatts", ColumnType::Long),
            col("relchecks", ColumnType::Long),
            col("relhasrules", ColumnType::Bool),
            col("relhastriggers", ColumnType::Bool),
            col("relhassubclass", ColumnType::Bool),
            col("relrowsecurity", ColumnType::Bool),
            col("relforcerowsecurity", ColumnType::Bool),
            col("relfrozenxid", ColumnType::Long),
            col("relminmxid", ColumnType::Long),
            col("relispopulated", ColumnType::Bool),
            col("relreplident", ColumnType::Symbol),
            col("relispartition", ColumnType::Bool),
            col("relrewrite", ColumnType::Long),
            col("relacl", ColumnType::Symbol),
            col("reloptions", ColumnType::Symbol),
        ],
        "pg_attribute" => vec![
            col("attrelid", ColumnType::Long),
            col("attname", ColumnType::Symbol),
            col("attnum", ColumnType::Long),
            col("attnotnull", ColumnType::Bool),
            col("atttypid", ColumnType::Long),
            col("attlen", ColumnType::Long),
            col("attstorage", ColumnType::Symbol),
            col("attbyval", ColumnType::Bool),
            col("attalign", ColumnType::Symbol),
            col("attndims", ColumnType::Long),
            col("attcollation", ColumnType::Long),
            col("attstattarget", ColumnType::Long),
            col("attacl", ColumnType::Symbol),
            col("attoptions", ColumnType::Symbol),
            col("attfdwoptions", ColumnType::Symbol),
            col("attmissingval", ColumnType::Symbol),
            col("atttypmod", ColumnType::Long),
            col("attcacheoff", ColumnType::Long),
            col("attcompression", ColumnType::Symbol),
            col("attgenerated", ColumnType::Symbol),
            col("attidentity", ColumnType::Symbol),
            col("attisdropped", ColumnType::Bool),
            col("attislocal", ColumnType::Bool),
            col("attinhcount", ColumnType::Long),
            col("atthasdef", ColumnType::Bool),
        ],
        "pg_type" => vec![
            col("oid", ColumnType::Long),
            col("typname", ColumnType::Symbol),
            col("typnamespace", ColumnType::Long),
            col("typowner", ColumnType::Long),
            col("typlen", ColumnType::Long),
            col("typbyval", ColumnType::Bool),
            col("typtype", ColumnType::Symbol),
            col("typcategory", ColumnType::Symbol),
            col("typispreferred", ColumnType::Bool),
            col("typisdefined", ColumnType::Bool),
            col("typdelim", ColumnType::Symbol),
            col("typrelid", ColumnType::Long),
            col("typelem", ColumnType::Long),
            col("typarray", ColumnType::Long),
            col("typinput", ColumnType::Long),
            col("typoutput", ColumnType::Long),
            col("typreceive", ColumnType::Long),
            col("typsend", ColumnType::Long),
            col("typmodin", ColumnType::Long),
            col("typmodout", ColumnType::Long),
            col("typanalyze", ColumnType::Long),
            col("typalign", ColumnType::Symbol),
            col("typstorage", ColumnType::Symbol),
            col("typnotnull", ColumnType::Bool),
            col("typbasetype", ColumnType::Long),
            col("typtypmod", ColumnType::Long),
            col("typndims", ColumnType::Long),
            col("typcollation", ColumnType::Long),
            col("typdefaultbin", ColumnType::Symbol),
            col("typdefault", ColumnType::Symbol),
            col("typacl", ColumnType::Symbol),
        ],
        "pg_database" => vec![
            col("oid", ColumnType::Long),
            col("datname", ColumnType::Symbol),
            col("datdba", ColumnType::Long),
            col("encoding", ColumnType::Long),
            col("datlocprovider", ColumnType::Symbol),
            col("datistemplate", ColumnType::Bool),
            col("datallowconn", ColumnType::Bool),
            col("datconnlimit", ColumnType::Long),
            col("dattablespace", ColumnType::Long),
            col("datcollate", ColumnType::Symbol),
            col("datctype", ColumnType::Symbol),
            col("datcollversion", ColumnType::Symbol),
            col("datacl", ColumnType::Symbol),
            col("daticulocale", ColumnType::Symbol),
            col("daticurules", ColumnType::Symbol),
        ],
        "pg_roles" => vec![
            col("oid", ColumnType::Long),
            col("rolname", ColumnType::Symbol),
            col("rolsuper", ColumnType::Bool),
            col("rolinherit", ColumnType::Bool),
            col("rolcreaterole", ColumnType::Bool),
            col("rolcreatedb", ColumnType::Bool),
            col("rolcanlogin", ColumnType::Bool),
            col("rolreplication", ColumnType::Bool),
            col("rolconnlimit", ColumnType::Long),
            col("rolpassword", ColumnType::Symbol),
            col("rolvaliduntil", ColumnType::Timestamp),
            col("rolbypassrls", ColumnType::Bool),
        ],
        "pg_user" => vec![
            col("oid", ColumnType::Long),
            col("usename", ColumnType::Symbol),
            col("usesysid", ColumnType::Long),
            col("usecreatedb", ColumnType::Bool),
            col("usesuper", ColumnType::Bool),
            col("userepl", ColumnType::Bool),
            col("usepassword", ColumnType::Symbol),
        ],
        "pg_settings" => vec![
            col("name", ColumnType::Symbol),
            col("setting", ColumnType::Symbol),
            col("unit", ColumnType::Symbol),
            col("category", ColumnType::Symbol),
            col("short_desc", ColumnType::Symbol),
            col("extra_desc", ColumnType::Symbol),
            col("context", ColumnType::Symbol),
            col("vartype", ColumnType::Symbol),
            col("source", ColumnType::Symbol),
            col("min_val", ColumnType::Symbol),
            col("max_val", ColumnType::Symbol),
            col("enumvals", ColumnType::Symbol),
            col("boot_val", ColumnType::Symbol),
            col("reset_val", ColumnType::Symbol),
            col("sourcefile", ColumnType::Symbol),
            col("sourceline", ColumnType::Long),
        ],
        "pg_proc" => vec![
            col("oid", ColumnType::Long),
            col("proname", ColumnType::Symbol),
            col("pronamespace", ColumnType::Long),
            col("proowner", ColumnType::Long),
            col("prolang", ColumnType::Long),
            col("procost", ColumnType::Float),
            col("prorows", ColumnType::Float),
            col("proparallel", ColumnType::Symbol),
            col("pronargs", ColumnType::Long),
            col("pronargtypes", ColumnType::Symbol),
            col("proargtypes", ColumnType::Symbol),
            col("proallargtypes", ColumnType::Symbol),
            col("proargmodes", ColumnType::Symbol),
            col("proargnames", ColumnType::Symbol),
            col("proargdefaults", ColumnType::Symbol),
            col("protrftypes", ColumnType::Symbol),
            col("prorettype", ColumnType::Long),
            col("prosupport", ColumnType::Long),
            col("prokind", ColumnType::Symbol),
            col("prosecdef", ColumnType::Bool),
            col("proleakproof", ColumnType::Bool),
            col("proisstrict", ColumnType::Bool),
            col("proretset", ColumnType::Bool),
            col("provolatile", ColumnType::Symbol),
            col("prosrc", ColumnType::Symbol),
            col("probin", ColumnType::Symbol),
            col("proconfig", ColumnType::Symbol),
            col("proacl", ColumnType::Symbol),
        ],
        "pg_index" => vec![
            col("indexrelid", ColumnType::Long),
            col("indrelid", ColumnType::Long),
            col("indnatts", ColumnType::Long),
            col("indnattsprops", ColumnType::Long),
            col("indisunique", ColumnType::Bool),
            col("indisprimary", ColumnType::Bool),
            col("indisexclusion", ColumnType::Bool),
            col("indimmediate", ColumnType::Bool),
            col("indisclustered", ColumnType::Bool),
            col("indisvalid", ColumnType::Bool),
            col("indcheckxmin", ColumnType::Bool),
            col("indisready", ColumnType::Bool),
            col("indislive", ColumnType::Bool),
            col("indisreplident", ColumnType::Bool),
            // int2vector (OID 22) in PG: the typmod marker makes
            // `pg_typeof(indkey)` report `int2vector`.
            col_t(
                "indkey",
                ColumnType::Symbol,
                crate::types::SYMBOL_INT2VECTOR_TYPMOD,
            ),
            col("indcollation", ColumnType::Symbol),
            col("indclass", ColumnType::Symbol),
            // int2vector like indkey (PG position, after indclass):
            // pgjdbc getIndexInfo reads indoption[ordinal_position-1]
            // bit 0 for ASC_OR_DESC.
            col_t(
                "indoption",
                ColumnType::Symbol,
                crate::types::SYMBOL_INT2VECTOR_TYPMOD,
            ),
            col("indexprs", ColumnType::Symbol),
            col("indpred", ColumnType::Symbol),
            // PostgreSQL 11+ / 15+ columns read by SQLAlchemy 2.x and
            // pgjdbc. INCLUDE columns are not modelled, so indnkeyatts
            // equals indnatts and NULLS NOT DISTINCT is always false.
            col("indnkeyatts", ColumnType::Long),
            col("indnullsnotdistinct", ColumnType::Bool),
        ],
        "pg_constraint" => vec![
            col("oid", ColumnType::Long),
            col("conname", ColumnType::Symbol),
            col("connamespace", ColumnType::Long),
            col("contype", ColumnType::Symbol),
            col("condeferrable", ColumnType::Bool),
            col("condeferred", ColumnType::Bool),
            col("convalidated", ColumnType::Bool),
            col("conrelid", ColumnType::Long),
            col("contypid", ColumnType::Long),
            col("conindid", ColumnType::Long),
            col("conparentid", ColumnType::Long),
            col("confrelid", ColumnType::Long),
            col("confupdtype", ColumnType::Symbol),
            col("confdeltype", ColumnType::Symbol),
            col("confmatchtype", ColumnType::Symbol),
            col("conislocal", ColumnType::Bool),
            col("coninhcount", ColumnType::Long),
            col("connoinherit", ColumnType::Bool),
            col("conkey", ColumnType::Symbol),
            col("confkey", ColumnType::Symbol),
            col("conpfeqop", ColumnType::Symbol),
            col("conppeqop", ColumnType::Symbol),
            col("conffeqop", ColumnType::Symbol),
            col("confdelsetcols", ColumnType::Symbol),
            col("conexclop", ColumnType::Symbol),
            col("conbin", ColumnType::Symbol),
        ],
        "pg_description" => vec![
            col("objoid", ColumnType::Long),
            col("classoid", ColumnType::Long),
            col("objsubid", ColumnType::Long),
            col("description", ColumnType::Symbol),
        ],
        "pg_attrdef" => vec![
            col("oid", ColumnType::Long),
            col("adrelid", ColumnType::Long),
            col("adnum", ColumnType::Long),
            col("adbin", ColumnType::Symbol),
        ],
        "pg_am" => vec![
            col("oid", ColumnType::Long),
            col("amname", ColumnType::Symbol),
            col("amhandler", ColumnType::Long),
            col("amtype", ColumnType::Symbol),
        ],
        "pg_tablespace" => vec![
            col("oid", ColumnType::Long),
            col("spcname", ColumnType::Symbol),
            col("spcowner", ColumnType::Long),
            col("spcacl", ColumnType::Symbol),
            col("spcoptions", ColumnType::Symbol),
        ],
        "pg_tables" => vec![
            col("schemaname", ColumnType::Symbol),
            col("tablename", ColumnType::Symbol),
            col("tableowner", ColumnType::Symbol),
            col("tablespace", ColumnType::Symbol),
            col("hasindexes", ColumnType::Bool),
            col("hasrules", ColumnType::Bool),
            col("hastriggers", ColumnType::Bool),
            col("rowsecurity", ColumnType::Bool),
        ],
        "tables" => vec![
            col("table_catalog", ColumnType::Symbol),
            col("table_schema", ColumnType::Symbol),
            col("table_name", ColumnType::Symbol),
            col("table_type", ColumnType::Symbol),
            col("self_referencing_column_name", ColumnType::Symbol),
            col("reference_generation", ColumnType::Symbol),
            col("user_defined_type_catalog", ColumnType::Symbol),
            col("user_defined_type_schema", ColumnType::Symbol),
            col("user_defined_type_name", ColumnType::Symbol),
            col("is_insertable_into", ColumnType::Symbol),
            col("is_typed", ColumnType::Symbol),
            col("commit_action", ColumnType::Symbol),
        ],
        "columns" => vec![
            col("table_catalog", ColumnType::Symbol),
            col("table_schema", ColumnType::Symbol),
            col("table_name", ColumnType::Symbol),
            col("column_name", ColumnType::Symbol),
            col("ordinal_position", ColumnType::Long),
        ],
        "schemata" => vec![
            col("catalog_name", ColumnType::Symbol),
            col("schema_name", ColumnType::Symbol),
            col("schema_owner", ColumnType::Symbol),
        ],
        "pg_extension" => vec![
            col("oid", ColumnType::Long),
            col("extname", ColumnType::Symbol),
            col("extowner", ColumnType::Long),
            col("extnamespace", ColumnType::Long),
            col("extrelocatable", ColumnType::Bool),
            col("extversion", ColumnType::Symbol),
            col("extconfig", ColumnType::Symbol),
            col("extcondition", ColumnType::Symbol),
        ],
        "pg_views" => vec![
            col("schemaname", ColumnType::Symbol),
            col("viewname", ColumnType::Symbol),
            col("viewowner", ColumnType::Symbol),
            col("definition", ColumnType::Symbol),
        ],
        "pg_indexes" => vec![
            col("schemaname", ColumnType::Symbol),
            col("tablename", ColumnType::Symbol),
            col("indexname", ColumnType::Symbol),
            col("tablespace", ColumnType::Symbol),
            col("indexdef", ColumnType::Symbol),
        ],
        "pg_matviews" => vec![
            col("schemaname", ColumnType::Symbol),
            col("matviewname", ColumnType::Symbol),
            col("matviewowner", ColumnType::Symbol),
            col("tablespace", ColumnType::Symbol),
            col("hasindexes", ColumnType::Bool),
            col("ispopulated", ColumnType::Bool),
            col("definition", ColumnType::Symbol),
        ],
        "pg_trigger" => vec![
            col("oid", ColumnType::Long),
            col("tgname", ColumnType::Symbol),
            col("tgrelid", ColumnType::Long),
            col("tgparentid", ColumnType::Long),
            col("tgfoid", ColumnType::Long),
            col("tgtype", ColumnType::Long),
            col("tgenabled", ColumnType::Symbol),
            col("tgisinternal", ColumnType::Bool),
            col("tgconstrrelid", ColumnType::Long),
            col("tgconstrindid", ColumnType::Long),
            col("tgconstraint", ColumnType::Long),
            col("tgdeferrable", ColumnType::Bool),
            col("tginitdeferred", ColumnType::Bool),
            col("tgnargs", ColumnType::Long),
            col("tgattr", ColumnType::Symbol),
            col("tgargs", ColumnType::Symbol),
            col("tgqual", ColumnType::Symbol),
            col("tgoldtable", ColumnType::Symbol),
            col("tgnewtable", ColumnType::Symbol),
        ],
        "pg_rewrite" => vec![
            col("oid", ColumnType::Long),
            col("rulename", ColumnType::Symbol),
            col("ev_class", ColumnType::Long),
            col("ev_type", ColumnType::Symbol),
            col("ev_enabled", ColumnType::Symbol),
            col("is_instead", ColumnType::Bool),
            col("ev_qual", ColumnType::Symbol),
            col("ev_action", ColumnType::Symbol),
        ],
        "pg_policy" => vec![
            col("oid", ColumnType::Long),
            col("polname", ColumnType::Symbol),
            col("polrelid", ColumnType::Long),
            col("polcmd", ColumnType::Symbol),
            col("polpermissive", ColumnType::Bool),
            col("polroles", ColumnType::Symbol),
            col("polqual", ColumnType::Symbol),
            col("polwithcheck", ColumnType::Symbol),
        ],
        "pg_inherits" => vec![
            col("inhrelid", ColumnType::Long),
            col("inhparent", ColumnType::Long),
            col("inhseqno", ColumnType::Long),
            col("inhdetachpending", ColumnType::Bool),
        ],
        "pg_statistic_ext" => vec![
            col("oid", ColumnType::Long),
            col("stxname", ColumnType::Symbol),
            col("stxnamespace", ColumnType::Long),
            col("stxowner", ColumnType::Long),
            col("stxrelid", ColumnType::Long),
            col("stxstattarget", ColumnType::Long),
            col("stxattrnum", ColumnType::Symbol),
            col("stxdexprs", ColumnType::Symbol),
            col("stxexprs", ColumnType::Symbol),
            col("stxkind", ColumnType::Symbol),
        ],
        "pg_statistic_ext_data" => vec![
            col("stxoid", ColumnType::Long),
            col("stxdstats", ColumnType::Symbol),
        ],
        "pg_publication_namespace" => vec![
            col("pnpubid", ColumnType::Long),
            col("pnnamespace", ColumnType::Long),
        ],
        "pg_depend" => vec![
            col("classid", ColumnType::Long),
            col("objid", ColumnType::Long),
            col("objsubid", ColumnType::Long),
            col("refclassid", ColumnType::Long),
            col("refobjid", ColumnType::Long),
            col("refobjsubid", ColumnType::Long),
            col("deptype", ColumnType::Symbol),
        ],
        "pg_publication" => vec![
            col("oid", ColumnType::Long),
            col("pubname", ColumnType::Symbol),
            col("pubowner", ColumnType::Long),
            col("puballtables", ColumnType::Bool),
            col("pubinsert", ColumnType::Bool),
            col("pubupdate", ColumnType::Bool),
            col("pubdelete", ColumnType::Bool),
            col("pubtruncate", ColumnType::Bool),
            col("pubviaroot", ColumnType::Bool),
            col("pubgenerated", ColumnType::Symbol),
        ],
        "pg_publication_rel" => vec![
            col("prrelid", ColumnType::Long),
            col("prpubid", ColumnType::Long),
            col("prqual", ColumnType::Symbol),
            col("prattrs", ColumnType::Symbol),
        ],
        // Broader psql describe net (\\do, \\dc, \\dL, \\dC, \\da,
        // text-search \\dA*, FDW \\de*, \\dy, \\dRp/\\dRs, \\d...):
        // empty stubs with PG16 column sets.
        "pg_operator" => vec![
            col("oid", ColumnType::Long),
            col("oprname", ColumnType::Symbol),
            col("oprnamespace", ColumnType::Long),
            col("oprkind", ColumnType::Symbol),
            col("oprcanmerge", ColumnType::Bool),
            col("oprcanhash", ColumnType::Bool),
            col("oprleft", ColumnType::Long),
            col("oprright", ColumnType::Long),
            col("oprresult", ColumnType::Long),
            col("oprcom", ColumnType::Long),
            col("oprnegate", ColumnType::Long),
            col("oprcode", ColumnType::Long),
            col("oprrest", ColumnType::Long),
            col("oprjoin", ColumnType::Long),
        ],
        "pg_cast" => vec![
            col("castsource", ColumnType::Long),
            col("casttarget", ColumnType::Long),
            col("castfunc", ColumnType::Long),
            col("castcontext", ColumnType::Symbol),
            col("castmethod", ColumnType::Symbol),
        ],
        "pg_language" => vec![
            col("oid", ColumnType::Long),
            col("lanname", ColumnType::Symbol),
            col("lanowner", ColumnType::Long),
            col("lanispltrusted", ColumnType::Bool),
            col("lanpltrusted", ColumnType::Bool),
            col("lanplcallfoid", ColumnType::Long),
            col("laninline", ColumnType::Long),
            col("lanvalidator", ColumnType::Long),
            col("lanacl", ColumnType::Symbol),
        ],
        "pg_collation" => vec![
            col("oid", ColumnType::Long),
            col("collname", ColumnType::Symbol),
            col("collnamespace", ColumnType::Long),
            col("collowner", ColumnType::Long),
            col("collprovider", ColumnType::Symbol),
            col("collisdeterministic", ColumnType::Bool),
            col("collencoding", ColumnType::Long),
            col("collcollate", ColumnType::Symbol),
            col("collctype", ColumnType::Symbol),
            col("colliculocale", ColumnType::Symbol),
            col("collicurules", ColumnType::Symbol),
            col("collversion", ColumnType::Symbol),
        ],
        "pg_conversion" => vec![
            col("oid", ColumnType::Long),
            col("conname", ColumnType::Symbol),
            col("connamespace", ColumnType::Long),
            col("conowner", ColumnType::Long),
            col("conforserver", ColumnType::Bool),
            col("conproc", ColumnType::Long),
            col("condefault", ColumnType::Bool),
            col("conforencoding", ColumnType::Long),
            col("contoencoding", ColumnType::Long),
        ],
        "pg_aggregate" => vec![
            col("oid", ColumnType::Long),
            col("aggfnoid", ColumnType::Long),
            col("aggkind", ColumnType::Symbol),
            col("aggnumdirectargs", ColumnType::Long),
            col("aggtransfn", ColumnType::Long),
            col("aggfinalfn", ColumnType::Long),
            col("aggcombinefn", ColumnType::Long),
            col("aggserialfn", ColumnType::Long),
            col("aggdeserialfn", ColumnType::Long),
            col("aggfinalextra", ColumnType::Bool),
            col("aggfinalmodify", ColumnType::Symbol),
            col("aggsortop", ColumnType::Long),
            col("aggtranstype", ColumnType::Long),
            col("aggtransspace", ColumnType::Long),
            col("aggmtransfn", ColumnType::Long),
            col("aggminputfn", ColumnType::Long),
            col("aggminvtransfn", ColumnType::Long),
            col("aggmfinalfn", ColumnType::Long),
            col("aggfinalspace", ColumnType::Long),
            col("aggmtransspace", ColumnType::Long),
            col("agginitval", ColumnType::Symbol),
            col("aggminitval", ColumnType::Symbol),
        ],
        "pg_ts_config" => vec![
            col("oid", ColumnType::Long),
            col("cfgname", ColumnType::Symbol),
            col("cfgnamespace", ColumnType::Long),
            col("cfgowner", ColumnType::Long),
            col("cfgparser", ColumnType::Long),
        ],
        "pg_ts_dict" => vec![
            col("oid", ColumnType::Long),
            col("dictname", ColumnType::Symbol),
            col("dictnamespace", ColumnType::Long),
            col("dictowner", ColumnType::Long),
            col("dicttemplate", ColumnType::Long),
            col("dictinitoption", ColumnType::Symbol),
        ],
        "pg_ts_parser" => vec![
            col("oid", ColumnType::Long),
            col("prsname", ColumnType::Symbol),
            col("prsnamespace", ColumnType::Long),
            col("prsstart", ColumnType::Long),
            col("prstoken", ColumnType::Long),
            col("prsend", ColumnType::Long),
            col("prsheadline", ColumnType::Long),
            col("prslextype", ColumnType::Long),
        ],
        "pg_ts_template" => vec![
            col("oid", ColumnType::Long),
            col("tmplname", ColumnType::Symbol),
            col("tmplnamespace", ColumnType::Long),
            col("tmplinit", ColumnType::Long),
            col("tmpllexize", ColumnType::Long),
        ],
        "pg_foreign_data_wrapper" => vec![
            col("oid", ColumnType::Long),
            col("fdwname", ColumnType::Symbol),
            col("fdwowner", ColumnType::Long),
            col("fdwhandler", ColumnType::Long),
            col("fdwvalidator", ColumnType::Long),
            col("fdwacl", ColumnType::Symbol),
            col("fdwoptions", ColumnType::Symbol),
        ],
        "pg_foreign_server" => vec![
            col("oid", ColumnType::Long),
            col("srvname", ColumnType::Symbol),
            col("srvowner", ColumnType::Long),
            col("srvfdw", ColumnType::Long),
            col("srvtype", ColumnType::Symbol),
            col("srvversion", ColumnType::Symbol),
            col("srvacl", ColumnType::Symbol),
            col("srvoptions", ColumnType::Symbol),
        ],
        "pg_user_mapping" => vec![
            col("oid", ColumnType::Long),
            col("umuser", ColumnType::Long),
            col("umserver", ColumnType::Long),
            col("umoptions", ColumnType::Symbol),
        ],
        "pg_event_trigger" => vec![
            col("oid", ColumnType::Long),
            col("evtname", ColumnType::Symbol),
            col("evtevent", ColumnType::Symbol),
            col("evtowner", ColumnType::Long),
            col("evtenabled", ColumnType::Symbol),
            col("evtfoid", ColumnType::Long),
            col("evttags", ColumnType::Symbol),
        ],
        "pg_subscription" => vec![
            col("oid", ColumnType::Long),
            col("subdbid", ColumnType::Long),
            col("subname", ColumnType::Symbol),
            col("subowner", ColumnType::Long),
            col("subenabled", ColumnType::Bool),
            col("subbinary", ColumnType::Bool),
            col("substream", ColumnType::Symbol),
            col("subtwophasestate", ColumnType::Symbol),
            col("subdisableonerr", ColumnType::Bool),
            col("subconninfo", ColumnType::Symbol),
            col("subslotname", ColumnType::Symbol),
            col("subsynccommit", ColumnType::Symbol),
            col("subpublications", ColumnType::Symbol),
        ],
        "pg_largeobject_metadata" => vec![
            col("oid", ColumnType::Long),
            col("lomowner", ColumnType::Long),
            col("lomacl", ColumnType::Symbol),
        ],
        "pg_foreign_table" => vec![
            col("ftrelid", ColumnType::Long),
            col("ftserver", ColumnType::Long),
            col("ftoptions", ColumnType::Symbol),
        ],
        "pg_db_role_setting" => vec![
            col("setdatabase", ColumnType::Long),
            col("setrole", ColumnType::Long),
            col("setconfig", ColumnType::Symbol),
        ],
        "pg_opclass" => vec![
            col("oid", ColumnType::Long),
            col("opcname", ColumnType::Symbol),
            col("opcnamespace", ColumnType::Long),
            col("opcowner", ColumnType::Long),
            col("opcmethod", ColumnType::Long),
            col("opcdefault", ColumnType::Bool),
            col("opckeytype", ColumnType::Long),
        ],
        "pg_opfamily" => vec![
            col("oid", ColumnType::Long),
            col("opfname", ColumnType::Symbol),
            col("opfnamespace", ColumnType::Long),
            col("opfowner", ColumnType::Long),
            col("opfmethod", ColumnType::Long),
        ],
        // system_views.sql views handled as empty stubs (pg_roles /
        // pg_user / pg_tables / pg_settings are populated in
        // build_virtual_defs instead).
        "pg_shadow" => vec![
            col("usename", ColumnType::Symbol),
            col("usesysid", ColumnType::Long),
            col("usecreatedb", ColumnType::Bool),
            col("usesuper", ColumnType::Bool),
            col("userepl", ColumnType::Bool),
            col("usebypassrls", ColumnType::Bool),
            col("passwd", ColumnType::Symbol),
            col("valuntil", ColumnType::Timestamp),
            col("useconfig", ColumnType::Symbol),
        ],
        "pg_group" => vec![
            col("groname", ColumnType::Symbol),
            col("grosysid", ColumnType::Long),
            col("grolist", ColumnType::Symbol),
        ],
        "pg_policies" => vec![
            col("schemaname", ColumnType::Symbol),
            col("tablename", ColumnType::Symbol),
            col("policyname", ColumnType::Symbol),
            col("permissive", ColumnType::Symbol),
            col("roles", ColumnType::Symbol),
            col("cmd", ColumnType::Symbol),
            col("qual", ColumnType::Symbol),
            col("with_check", ColumnType::Symbol),
        ],
        "pg_rules" => vec![
            col("schemaname", ColumnType::Symbol),
            col("tablename", ColumnType::Symbol),
            col("rulename", ColumnType::Symbol),
            col("definition", ColumnType::Symbol),
        ],
        // system_views.sql view over pg_user_mapping/pg_foreign_server
        // (referenced by describe.c's \des listing); empty stub.
        "pg_user_mappings" => vec![
            col("umid", ColumnType::Long),
            col("srvid", ColumnType::Long),
            col("srvname", ColumnType::Symbol),
            col("umuser", ColumnType::Long),
            col("usename", ColumnType::Symbol),
            col("umoptions", ColumnType::Symbol),
        ],
        _ => vec![col("oid", ColumnType::Long)],
    }
}
