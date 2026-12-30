use super::*;

/// One described result column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResultColumnDesc {
    /// Output column name.
    pub name: String,
    /// Output column type.
    pub ty: SqlType,
}

/// Result of [`Engine::prepare`]: parameter count/types plus the
/// planned output columns (empty for non-SELECT statements).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Prepared {
    /// Number of parameters (`max $n`, or the count of `?`).
    pub param_count: usize,
    /// Per-parameter client type OIDs (`None` = unknown/inferred),
    /// padded to `param_count`.
    pub param_types: Vec<Option<u32>>,
    /// Output columns for `SELECT` (empty otherwise).
    pub result_columns: Vec<ResultColumnDesc>,
}

/// Namespace OIDs for the virtual catalogs.
pub(crate) const NS_PG_CATALOG: i64 = 11;
pub(crate) const NS_PUBLIC: i64 = 2200;
pub(crate) const NS_INFO_SCHEMA: i64 = 16385;

/// Lowercased user-table names in catalog (sorted) order.
pub(crate) fn user_table_names(engine: &crate::Engine) -> Vec<String> {
    let catalog = match engine.catalog().read() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    catalog
        .keys()
        .filter(|k| !is_virtual_name(k.as_str()))
        .cloned()
        .collect()
}

impl crate::Engine {
    /// Plan-only preparation: counts parameters and resolves output
    /// columns without executing. `SELECT` against catalog tables
    /// works because virtual catalogs are refreshed first when the
    /// SQL mentions them.
    pub fn prepare(&self, sql: &str) -> Result<Prepared> {
        self.prepare_typed(sql, &[])
    }

    /// Parameter count/types for a statement WITHOUT planning it:
    /// parse, count placeholders, then run the same cast/column
    /// inference `prepare_typed` performs. The wire layer calls this
    /// at Parse time on every statement; a full `prepare_typed`
    /// (substitute + rewrite + plan, up to six modes) there made
    /// pipelined parameterized execution (executemany) several
    /// times slower than main, which does not prepare at Parse.
    /// `Prepared.param_types` is exactly these inferred hints, so
    /// the results are interchangeable for ParameterDescription
    /// and binary parameter decoding. `None` when the statement
    /// does not parse (or exceeds the placeholder cap); callers
    /// fall back to the client-supplied hints.
    pub fn inferred_param_count_types(
        &self,
        sql: &str,
        param_oids: &[Option<u32>],
    ) -> Option<(usize, Vec<Option<u32>>)> {
        let (stmt, _) = self.parse_one(sql).ok()?;
        self.inferred_param_count_types_parsed(&stmt, param_oids)
    }

    /// [`Self::inferred_param_count_types`] for a statement the caller
    /// has already parsed (the pgwire Parse path parses once for
    /// validation, then infers; re-parsing there cost a full sqlparser
    /// pass per unnamed-protocol execution for point selects
    /// regression measured −9.2% ops vs pristine main).
    pub fn inferred_param_count_types_parsed(
        &self,
        stmt: &sast::Statement,
        param_oids: &[Option<u32>],
    ) -> Option<(usize, Vec<Option<u32>>)> {
        let param_count = placeholder_count(stmt);
        if param_count > MAX_PLACEHOLDER_PARAMS {
            return None;
        }
        let mut hints: Vec<Option<u32>> = (0..param_count)
            .map(|i| param_oids.get(i).copied().flatten())
            .collect();
        infer_param_types(stmt, self, &mut hints);
        Some((param_count, hints))
    }

    /// Like [`Engine::prepare`], with client-supplied parameter type
    /// OID hints (`None` per slot = unknown).
    pub fn prepare_typed(&self, sql: &str, param_oids: &[Option<u32>]) -> Result<Prepared> {
        let (stmt, extras) = self.parse_one(sql)?;
        // Install the virtual catalogs for planning; the merged
        // snapshot itself is only needed by the executing query.
        let _ = maybe_refresh(self, sql)?;
        let param_count = placeholder_count(&stmt);
        if param_count > MAX_PLACEHOLDER_PARAMS {
            return Err(Error::TypeError(format!(
                "statement requires {param_count} parameters, exceeding the maximum of {MAX_PLACEHOLDER_PARAMS}"
            )));
        }
        let mut hints: Vec<Option<u32>> = (0..param_count)
            .map(|i| param_oids.get(i).copied().flatten())
            .collect();
        // asyncpg sends no parameter OIDs: infer typed slots from explicit
        // casts and column comparisons so ParameterDescription is not OID 705.
        // Param inference is not skipped on the
        // prescan-skip path. Measured cost is ~0.11us/call
        // phase timing), far below the rewrite cost the prescan
        // removes, while skipping it breaks typed ParameterDescription
        // for asyncpg/pgjdbc (pgjdbc sends OID 0
        // slots and relies on inference for DATE/TIMESTAMP encoding).
        infer_param_types(&stmt, self, &mut hints);
        // asyncpg's codec-introspection query (#665) cannot be planned
        // (correlated CASE subqueries + recursive CTE over pg_type), but
        // its result shape is fixed: answer Describe from the recognised
        // query's known columns and let the execute hook answer the rows.
        // Recognition is exact-text (whitespace-normalised) and requires
        // the single `$1::oid[]` bind, so no other statement changes shape.
        if param_count == 1 && is_asyncpg_intro_query(sql) {
            return Ok(Prepared {
                param_count,
                // The bind is `$1::oid[]`: PostgreSQL reports 1028 for it
                // regardless of what the generic ANY/cast inference
                // guessed from the surrounding shape.
                param_types: vec![Some(1028)],
                result_columns: asyncpg_intro_result_columns(),
            });
        }
        // Plan with dummy literals; unknown-typed slots are tried as
        // NULL, then Long, Text and Timestamp so both `WHERE ts > $1`
        // and `LIMIT $1` plan successfully. Later modes (4, 5) retry
        // hinted slots with planning-safe values (step 1 rather than
        // the 0 dummy, which a constant TVF argument such as a
        // `generate_series` step rejects during rewrite) and
        // unhinted slots as Long(1) / array text, so Describe finds a
        // plan whenever the bound statement can plan at all.
        let mut first_err: Option<Error> = None;
        let mut plan: Option<LogicalPlan> = None;
        // The first mode consumes the parsed statement; later modes
        // re-parse `sql` for a fresh tree. Cloning the statement per
        // mode recursed over the whole AST and overflowed the stack
        // on deep expressions such as long AND chains (Finding 8).
        let mut stmt = Some(stmt);
        for mode in 0..6u8 {
            let dummies: Vec<Value> = (0..param_count)
                .map(|i| {
                    let hint = hints.get(i).copied().flatten();
                    let base = dummy_value(hint);
                    if mode >= 4 {
                        return match hint {
                            Some(OID_INT2) | Some(OID_INT4) | Some(OID_INT8) | Some(OID_OID) => {
                                Value::Long(1)
                            }
                            Some(OID_FLOAT4) | Some(OID_FLOAT8) => Value::Float(1.0),
                            Some(OID_BOOL) => Value::Bool(true),
                            Some(_) => {
                                if matches!(base, Value::Null) && mode == 4 {
                                    Value::Long(1)
                                } else if matches!(base, Value::Null) {
                                    Value::Text("{1}".to_string())
                                } else {
                                    base
                                }
                            }
                            None => {
                                if mode == 4 {
                                    Value::Long(1)
                                } else {
                                    Value::Text("{1}".to_string())
                                }
                            }
                        };
                    }
                    match base {
                        Value::Null => match mode {
                            1 => Value::Long(0),
                            2 => Value::Text(String::new()),
                            3 => Value::Timestamp(0),
                            _ => Value::Null,
                        },
                        other => other,
                    }
                })
                .collect();
            let mut attempt = match stmt.take() {
                Some(s) => s,
                None => self.parse_one(sql)?.0,
            };
            if substitute_params(&mut attempt, &dummies, &hints).is_err() {
                continue;
            }
            // Rewrite-time errors (e.g. a dummy zero TVF step) are
            // trial failures, not immediate Describe failures: a
            // later mode may plan. The first error is reported when
            // no mode plans.
            if let Err(e) = rewrite_statement_maybe(self, &mut attempt, sql) {
                if first_err.is_none() {
                    first_err = Some(e);
                }
                continue;
            }
            // N4b: Describe must type `nextval`/`currval`/`setval` without
            // executing them (a dry run that allocates would burn ids).
            if let Err(e) = super::super::seq_functions::rewrite_plan_only(&mut attempt) {
                if first_err.is_none() {
                    first_err = Some(e);
                }
                continue;
            }
            match self.plan_parsed(&attempt, extras.clone()) {
                Ok(p) => {
                    plan = Some(p);
                    break;
                }
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
        }
        let plan = match plan {
            Some(p) => p,
            None => {
                return Err(first_err
                    .unwrap_or_else(|| Error::TypeError("could not plan statement".to_string())));
            }
        };
        let result_columns = match &plan {
            LogicalPlan::Select(qp) => qp
                .output_names()
                .into_iter()
                .zip(qp.output_types())
                .map(|(name, ty)| ResultColumnDesc { name, ty })
                .collect(),
            LogicalPlan::Explain { .. } => vec![ResultColumnDesc {
                name: "QUERY PLAN".to_string(),
                ty: SqlType::Text,
            }],
            LogicalPlan::Backup { .. } => [
                "dest",
                "wal_seq",
                "term",
                "files",
                "bytes",
                "source_corrupt",
                "manifest_sha256",
            ]
            .iter()
            .enumerate()
            .map(|(i, name)| ResultColumnDesc {
                name: name.to_string(),
                ty: if i == 0 || i == 5 || i == 6 {
                    SqlType::Text
                } else {
                    SqlType::Long
                },
            })
            .collect(),
            LogicalPlan::Insert(insert) => insert
                .returning
                .iter()
                .map(|item| ResultColumnDesc {
                    name: item.name.clone(),
                    ty: item.expr.ty(),
                })
                .collect(),
            // `DELETE... RETURNING` also produces rows. Describe (the
            // extended protocol's portal/statement description) derives
            // its RowDescription from these columns; without them a
            // parameterized DELETE RETURNING sends DataRow without a
            // prior RowDescription and libpq/psycopg rejects the stream.
            LogicalPlan::Delete { returning, .. } | LogicalPlan::Update { returning, .. } => {
                returning
                    .iter()
                    .map(|item| ResultColumnDesc {
                        name: item.name.clone(),
                        ty: item.expr.ty(),
                    })
                    .collect()
            }
            _ => Vec::new(),
        };
        Ok(Prepared {
            param_count,
            param_types: hints,
            result_columns,
        })
    }

    /// Execute `sql` with `$1..` (or `?`) parameters substituted as
    /// typed AST literals.
    pub fn execute_params(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.execute_params_typed(sql, params, &[])
    }

    /// Like [`Engine::execute_params`], with per-parameter client type
    /// OID hints. Recorded in the metrics registry like
    /// [`Engine::execute_with_stats`].
    pub fn execute_params_typed(
        &self,
        sql: &str,
        params: &[Value],
        param_oids: &[Option<u32>],
    ) -> Result<QueryResult> {
        self.execute_params_typed_token(sql, params, param_oids, None)
    }

    /// Like [`Engine::execute_params_typed`], cooperatively
    /// cancellable via `token` (see [`Engine::execute_with_cancel`]).
    pub fn execute_params_typed_cancel(
        &self,
        sql: &str,
        params: &[Value],
        param_oids: &[Option<u32>],
        token: std::sync::Arc<crate::sql::CancelToken>,
    ) -> Result<QueryResult> {
        self.execute_params_typed_token(sql, params, param_oids, Some(token))
    }

    /// Like [`Engine::execute_params_typed_cancel`], with an explicit
    /// session id for the session-local `currval` of design §10.6.
    pub fn execute_params_typed_cancel_in_session(
        &self,
        sql: &str,
        params: &[Value],
        param_oids: &[Option<u32>],
        token: std::sync::Arc<crate::sql::CancelToken>,
        session_id: u64,
    ) -> Result<QueryResult> {
        let _session = super::super::sequences::enter_session(session_id);
        self.execute_params_typed_cancel(sql, params, param_oids, token)
    }

    pub(crate) fn execute_params_typed_token(
        &self,
        sql: &str,
        params: &[Value],
        param_oids: &[Option<u32>],
        token: Option<std::sync::Arc<crate::sql::CancelToken>>,
    ) -> Result<QueryResult> {
        let started = std::time::Instant::now();
        let kind = crate::ops::StatementKind::from_sql(sql);
        match self.execute_params_typed_inner(sql, params, param_oids, token) {
            Ok(r) => {
                let rows = match &r {
                    QueryResult::Command { tag, rows_affected } if tag == "INSERT" => {
                        *rows_affected
                    }
                    _ => 0,
                };
                self.metrics_registry()
                    .record_statement(kind, false, started.elapsed(), rows);
                Ok(r)
            }
            Err(e) => {
                self.metrics_registry()
                    .record_statement(kind, true, started.elapsed(), 0);
                Err(e)
            }
        }
    }

    fn execute_params_typed_inner(
        &self,
        sql: &str,
        params: &[Value],
        param_oids: &[Option<u32>],
        token: Option<std::sync::Arc<crate::sql::CancelToken>>,
    ) -> Result<QueryResult> {
        super::super::cancel::check_token(token.as_deref())?;
        self.maybe_matview_auto_refresh(sql);
        if let Some(r) = self.try_role_statement(sql, token.as_deref()) {
            return r;
        }
        // Phase 7b fast INSERT for prepared/extended executes:
        // literal+placeholder templates append directly. Parameter
        // count mismatches and other shapes fall back to the AST
        // substitution path below (which produces the proper error).
        // Inside an explicit transaction block the fast path is
        // skipped so the statement stages instead of appending
        // (the transactions design notes); autocommit pays one relaxed atomic load.
        let fast_insert = if self.explicit_tx_is_active_current() {
            None
        } else {
            super::super::exec::try_fast_insert(self, sql, params, param_oids, token.as_deref())
        };
        if let Some(res) = fast_insert {
            let rows = res?;
            return Ok(QueryResult::Command {
                tag: "INSERT".to_string(),
                rows_affected: rows,
            });
        }
        let (mut stmt, extras) = self.parse_one(sql)?;
        let overlay = maybe_refresh(self, sql)?;
        let param_count = placeholder_count(&stmt);
        if param_count > MAX_PLACEHOLDER_PARAMS {
            return Err(Error::TypeError(format!(
                "statement requires {param_count} parameters, exceeding the maximum of {MAX_PLACEHOLDER_PARAMS}"
            )));
        }
        if params.len() != param_count {
            return Err(Error::TypeError(format!(
                "bind supplies {} parameters, but prepared statement requires {param_count}",
                params.len()
            )));
        }
        let hints: Vec<Option<u32>> = (0..param_count)
            .map(|i| param_oids.get(i).copied().flatten())
            .collect();
        // asyncpg codec introspection (#665): answer the recognised
        // recursive-CTE query directly from the virtual pg_type catalog
        // (see `asyncpg_intro`); every other statement substitutes and
        // plans as before.
        if param_count == 1 && is_asyncpg_intro_query(sql) {
            return asyncpg_intro_execute(self, &params[0]);
        }
        substitute_params(&mut stmt, params, &hints)?;
        rewrite_statement_maybe(self, &mut stmt, sql)?;
        // N4b: the extended protocol has its own parse/execute path, so the
        // sequence-function rewrite and WAL flush must happen here too.
        let touched = super::super::seq_functions::rewrite(
            self,
            &mut stmt,
            super::super::sequences::current_session_id(),
        )?;
        let result = self.execute_parsed(&stmt, extras, token, overlay)?.0;
        if touched {
            super::super::seq_functions::flush_pending(self)?;
        }
        Ok(result)
    }
}

/// (optional qualifier, column name) for an identifier expression.
pub(super) fn column_ref_name(e: &sast::Expr) -> Option<(Option<String>, String)> {
    match e {
        sast::Expr::Identifier(id) => Some((None, id.value.to_ascii_lowercase())),
        sast::Expr::CompoundIdentifier(ids) => {
            let name = ids.last()?.value.to_ascii_lowercase();
            let qual = if ids.len() >= 2 {
                Some(ids[ids.len() - 2].value.to_ascii_lowercase())
            } else {
                None
            };
            Some((qual, name))
        }
        sast::Expr::Nested(inner) => column_ref_name(inner),
        _ => None,
    }
}

/// (alias, columns) for the user tables in a statement's FROM clauses.
/// Resolving against these rather than all tables avoids falsely treating an
/// unqualified `ts` as ambiguous when only one table in the query has it.
pub(super) fn from_table_columns(
    stmt: &sast::Statement,
    users: &[UserInfo],
) -> Vec<(String, Vec<crate::ColumnDef>)> {
    fn collect(
        q: &sast::Query,
        users: &[UserInfo],
        out: &mut Vec<(String, Vec<crate::ColumnDef>)>,
    ) {
        if let sast::SetExpr::Select(sel) = q.body.as_ref() {
            for tfj in &sel.from {
                let factors =
                    std::iter::once(&tfj.relation).chain(tfj.joins.iter().map(|j| &j.relation));
                for tf in factors {
                    if let sast::TableFactor::Table { name, alias, .. } = tf {
                        let tname = name
                            .0
                            .last()
                            .map(|p| p.to_string().to_ascii_lowercase())
                            .unwrap_or_default();
                        if let Some(u) = users.iter().find(|u| u.name.eq_ignore_ascii_case(&tname))
                        {
                            let a = alias
                                .as_ref()
                                .map(|a| a.name.value.to_ascii_lowercase())
                                .unwrap_or_else(|| tname.clone());
                            out.push((a, u.schema.clone()));
                        }
                    }
                }
            }
        }
    }
    let mut out = Vec::new();
    if let sast::Statement::Query(q) = stmt {
        collect(q, users, &mut out);
    }
    out
}

/// Fill unhinted parameter slots with a type inferred from unambiguous
/// syntactic context. asyncpg sends no parameter OIDs and trusts the server's
/// `ParameterDescription`; without this every parameter is reported as OID
/// 705 (unknown) and asyncpg refuses to bind temporal (and other typed)
/// arguments. Two unambiguous contexts are recognised:
///
///   * an explicit cast — `$1::timestamptz` has type 1184;
///   * a comparison against a typed column — `WHERE ts >= $1` with `ts`
///     TIMESTAMPTZ has type 1184.
///
/// A column whose type differs across the tables referenced by the query is
/// left unknown rather than guessed.
/// Lowercased table names a statement's inference can consult: the
/// FROM/JOIN factors of a top-level SELECT (mirroring
/// [`from_table_columns`]) plus the UPDATE/INSERT target table.
/// Inference never resolves columns of any other table, so gathering
/// every user table (catalog snapshot + per-table schema clones +
/// OID assignment) on each Parse was pure overhead
/// point-select regression.
pub(super) fn referenced_table_names(stmt: &sast::Statement) -> Vec<String> {
    fn push_name(out: &mut Vec<String>, name: &sast::ObjectName) {
        let t = name
            .0
            .last()
            .map(|p| p.to_string().to_ascii_lowercase())
            .unwrap_or_default();
        if !t.is_empty() && !out.contains(&t) {
            out.push(t);
        }
    }
    let mut out = Vec::new();
    match stmt {
        sast::Statement::Query(q) => {
            if let sast::SetExpr::Select(sel) = q.body.as_ref() {
                for tfj in &sel.from {
                    let factors =
                        std::iter::once(&tfj.relation).chain(tfj.joins.iter().map(|j| &j.relation));
                    for tf in factors {
                        if let sast::TableFactor::Table { name, .. } = tf {
                            push_name(&mut out, name);
                        }
                    }
                }
            }
        }
        sast::Statement::Update(upd) => {
            if let sast::TableFactor::Table { name, .. } = &upd.table.relation {
                push_name(&mut out, name);
            }
        }
        sast::Statement::Insert(ins) => {
            if let sast::TableObject::TableName(name) = &ins.table {
                push_name(&mut out, name);
            }
        }
        _ => {}
    }
    out
}

/// [`gather_users`] restricted to `names` (lowercased catalog keys),
/// inference-only: `row_count` stays 0 and `oid` is the plain FNV
/// candidate (inference never reads either field). Virtual catalog
/// tables are excluded exactly as in `gather_users`, so catalog
/// queries infer nothing from column types — unchanged semantics.
pub(super) fn gather_named_users(engine: &crate::Engine, names: &[String]) -> Vec<UserInfo> {
    if names.is_empty() {
        return Vec::new();
    }
    let catalog = match engine.catalog().read() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    names
        .iter()
        .filter_map(|n| {
            if is_virtual_name(n) {
                return None;
            }
            let handle = catalog.get(n)?;
            Some(UserInfo {
                name: handle.name().to_string(),
                oid: fnv1a_oid(n),
                schema: handle.schema().to_vec(),
                row_count: 0,
                is_matview: engine.matview_def(n).is_some(),
                populated: engine
                    .matview_def(n)
                    .as_ref()
                    .is_none_or(|def| def.populated),
            })
        })
        .collect()
}

pub(super) fn value_to_ast_expr(value: &Value, hint: Option<u32>) -> sast::Expr {
    fn string_value(text: &str) -> sast::Expr {
        sast::Expr::Value(sast::Value::SingleQuotedString(text.to_string()).into())
    }
    fn number_value(text: &str) -> sast::Expr {
        sast::Expr::Value(sast::Value::Number(text.to_string(), false).into())
    }
    fn cast_expr(inner: sast::Expr, data_type: sast::DataType) -> sast::Expr {
        sast::Expr::Cast {
            kind: sast::CastKind::DoubleColon,
            expr: Box::new(inner),
            data_type,
            format: None,
        }
    }
    match value {
        Value::Null => sast::Expr::Value(sast::Value::Null.into()),
        Value::Bool(b) => sast::Expr::Value(sast::Value::Boolean(*b).into()),
        Value::Long(v) => {
            if is_text_oid(hint) {
                string_value(&v.to_string())
            } else {
                number_value(&v.to_string())
            }
        }
        Value::Float(f) => {
            if is_text_oid(hint) {
                string_value(&format_float(*f))
            } else {
                number_value(&format_float(*f))
            }
        }
        Value::Numeric(d) => {
            let text = d.to_display_string();
            if is_text_oid(hint) {
                string_value(&text)
            } else {
                cast_expr(
                    string_value(&text),
                    sast::DataType::Numeric(sast::ExactNumberInfo::None),
                )
            }
        }
        Value::Text(s) => {
            if hint == Some(OID_TIMESTAMPTZ) {
                sast::Expr::TypedString(sast::TypedString {
                    data_type: sast::DataType::Timestamp(None, sast::TimezoneInfo::WithTimeZone),
                    value: sast::Value::SingleQuotedString(s.clone()).into(),
                    uses_odbc_syntax: false,
                })
            } else if let Some(o) = hint.filter(|o| is_array_oid(*o)) {
                // Whole-array parameter (`unnest($1)`, `= ANY($1)`):
                // keep the PostgreSQL array text, cast to the element
                // array type when known so constant folding (and the
                // empty-array template) sees a typed array.
                match array_elem_data_type(o) {
                    Some(elem) => cast_expr(
                        string_value(s),
                        sast::DataType::Array(sast::ArrayElemTypeDef::SquareBracket(
                            Box::new(elem),
                            None,
                        )),
                    ),
                    None => string_value(s),
                }
            } else if is_ts_oid(hint) {
                sast::Expr::TypedString(sast::TypedString {
                    data_type: sast::DataType::Timestamp(None, sast::TimezoneInfo::None),
                    value: sast::Value::SingleQuotedString(s.clone()).into(),
                    uses_odbc_syntax: false,
                })
            } else if is_int_oid(hint) {
                cast_expr(string_value(s), sast::DataType::BigInt(None))
            } else if is_float_oid(hint) {
                cast_expr(
                    string_value(s),
                    sast::DataType::Double(sast::ExactNumberInfo::None),
                )
            } else if hint == Some(OID_BOOL) {
                cast_expr(string_value(s), sast::DataType::Boolean)
            } else if hint == Some(OID_NUMERIC) {
                cast_expr(
                    string_value(s),
                    sast::DataType::Numeric(sast::ExactNumberInfo::None),
                )
            } else {
                string_value(s)
            }
        }
        Value::Timestamp(ns) => {
            let text = format_ts_full(*ns);
            sast::Expr::TypedString(sast::TypedString {
                data_type: sast::DataType::Timestamp(None, sast::TimezoneInfo::None),
                value: sast::Value::SingleQuotedString(text).into(),
                uses_odbc_syntax: false,
            })
        }
        Value::Date(ns) => sast::Expr::TypedString(sast::TypedString {
            data_type: sast::DataType::Date,
            value: sast::Value::SingleQuotedString(crate::sql::value::format_date_ns(*ns)).into(),
            uses_odbc_syntax: false,
        }),
        Value::TimestampTz(ns) => cast_expr(
            string_value(&crate::sql::value::format_timestamptz_ns(
                *ns,
                crate::sql::tz::current_zone(),
            )),
            sast::DataType::Timestamp(None, sast::TimezoneInfo::WithTimeZone),
        ),
        Value::Time(ns) => cast_expr(
            string_value(&crate::sql::value::format_time_ns(*ns)),
            sast::DataType::Time(None, sast::TimezoneInfo::None),
        ),
        Value::Interval(iv) => cast_expr(
            string_value(&crate::sql::tz::format_interval_pg(*iv)),
            sast::DataType::Interval {
                fields: None,
                precision: None,
            },
        ),
        Value::Uuid(u) => {
            if hint == Some(OID_UUID) {
                cast_expr(string_value(&u.to_string()), sast::DataType::Uuid)
            } else {
                string_value(&u.to_string())
            }
        }
    }
}

/// --- SQL-text prescan ---------------------------------------------------
/// Cheap case-insensitive SQL-text prescan: when the
/// text contains none of the trigger tokens below, `rewrite_statement`
/// is skipped entirely and the parsed statement is used as-is.
///
/// Token list derived hunk-by-hunk from every rewrite that
/// `rewrite_statement` + `sql::tvf::rewrite` + `rewrite_generate_series`
/// + `rewrite_correlated` can perform:
/// - `pg_`: every virtual catalog name (`pg_class`, ...), `pg_catalog.`
///   qualified names, the size-function folds (`pg_relation_size` etc.),
///   `_pg_expandarray`, and the FROM stubs (`pg_available_extensions`,
///   `pg_get_keywords`).
/// - `information_schema` + the unqualified information-schema relation
///   names in VIRTUAL_NAMES (`from columns`, `join tables`, ...).
/// - `tableoid`: qualified/bare tableoid folds and projection naming.
/// - `regclass`/`regtype`/`regproc`: the cast folds in `rewrite_expr`.
/// - `oid`: catalog oid columns drive several catalog-only shapes.
/// - `current_`: `current_schemas`/`current_schema`/`current_user`/
///   `current_role`/`current_catalog` rewrites; `session_user`/`user`:
///   the bare-keyword identifier rewrites.
/// - `privilege`/`acldefault`/`description`/`format_type`: brief-listed
///   catalog functions (scalar stubs, but catalog-shaped queries must
///   not take the zero-cost path).
/// - `unnest`/`generate_series`/`generate_subscripts`/`expandarray`:
///   TVF/SRF expansions in `tvf.rs` and the legacy series rewrite.
/// - `array`: `ARRAY(SELECT ...)` degradation and `array_upper` fold.
/// - `any(`/`all(` (+ whitespace variants): ANY/ALL literal folds.
/// - `extract`/`date_part`: interval-literal extract folds.
/// - `collate`: the COLLATE-strip rewrite (any collation).
/// - `exists`/`lateral` + `(`-optional-whitespace-`select`: subquery
///   shapes for TVF decorrelation, ANY/ALL subqueries and the legacy
///   correlated rewrite (checked structurally in the scan below).
/// - `distinct`: the `count(DISTINCT (a,b,...))` TVF transform.
///
/// The scan is a single pass over the bytes grouped by first letter
/// (no allocation, no lowercase copy). A hit is conservative: it only
/// means "run the full rewrite", never a correctness change.
pub(super) fn prescan_starts(b: &[u8], i: usize, tok: &[u8]) -> bool {
    b.len() >= i + tok.len() && b[i..i + tok.len()].eq_ignore_ascii_case(tok)
}

/// Base name of the first FROM relation in statement order — the relation
/// an unqualified `tableoid` system-column reference resolves to (e.g.
/// `pg_dump`'s `SELECT tableoid, ... FROM pg_type`).
pub(super) fn first_from_table(stmt: &sast::Statement) -> Option<String> {
    match stmt {
        sast::Statement::Query(q) => first_from_query(q),
        sast::Statement::Insert(ins) => ins.source.as_ref().and_then(|q| first_from_query(q)),
        _ => None,
    }
}

fn first_from_query(q: &sast::Query) -> Option<String> {
    first_from_setexpr(&q.body)
}

fn first_from_setexpr(body: &sast::SetExpr) -> Option<String> {
    match body {
        sast::SetExpr::Select(sel) => sel.from.iter().find_map(first_from_twj),
        sast::SetExpr::Query(q) => first_from_query(q),
        sast::SetExpr::SetOperation { left, .. } => first_from_setexpr(left),
        _ => None,
    }
}

fn first_from_twj(twj: &sast::TableWithJoins) -> Option<String> {
    first_from_tf(&twj.relation)
}

fn first_from_tf(tf: &sast::TableFactor) -> Option<String> {
    match tf {
        sast::TableFactor::Table { name, .. } => name.0.last().and_then(|p| match p {
            sast::ObjectNamePart::Identifier(id) => Some(id.value.to_ascii_lowercase()),
            _ => None,
        }),
        sast::TableFactor::Derived { subquery, .. } => first_from_query(subquery),
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => first_from_twj(table_with_joins),
        _ => None,
    }
}

/// Whether a query's outermost SELECT has an `unnest(...)` table function
/// in its FROM (correlated when its argument references an outer row).
pub(super) fn query_from_has_unnest(q: &sast::Query) -> bool {
    match &*q.body {
        sast::SetExpr::Select(sel) => sel.from.iter().any(|twj| {
            tf_has_unnest(&twj.relation) || twj.joins.iter().any(|j| tf_has_unnest(&j.relation))
        }),
        _ => false,
    }
}

fn tf_has_unnest(tf: &sast::TableFactor) -> bool {
    match tf {
        sast::TableFactor::Table { name, .. } => name
            .0
            .last()
            .and_then(|p| match p {
                sast::ObjectNamePart::Identifier(id) => {
                    Some(id.value.eq_ignore_ascii_case("unnest"))
                }
                _ => None,
            })
            .unwrap_or(false),
        sast::TableFactor::TableFunction { expr, .. } => {
            matches!(expr, sast::Expr::Function(f) if func_last_name(f).eq_ignore_ascii_case("unnest"))
        }
        // `FROM unnest(...)` parses as its own TableFactor variant.
        sast::TableFactor::UNNEST { .. } => true,
        _ => false,
    }
}

pub(super) fn strip_nested_ref(e: &sast::Expr) -> &sast::Expr {
    match e {
        sast::Expr::Nested(inner) => strip_nested_ref(inner),
        _ => e,
    }
}

/// Distinct base relations of the statement's top-level FROM
/// (subqueries excluded). Bare `tableoid` in the outer select
/// refers to the outer relation; the global alias map also
/// collects relations from scalar subqueries in the select list
/// (pg_dump's types query reads `pg_class` in one), which would
/// otherwise make the bare form look ambiguous.
pub(super) fn statement_top_bases(stmt: &sast::Statement) -> Vec<String> {
    fn factor_base(tf: &sast::TableFactor, out: &mut Vec<String>) {
        match tf {
            sast::TableFactor::Table { name, .. } => {
                if let Some(sast::ObjectNamePart::Identifier(id)) = name.0.last() {
                    out.push(id.value.to_ascii_lowercase());
                }
            }
            sast::TableFactor::NestedJoin {
                table_with_joins, ..
            } => twj_bases(table_with_joins, out),
            _ => {}
        }
    }
    fn twj_bases(tfj: &sast::TableWithJoins, out: &mut Vec<String>) {
        factor_base(&tfj.relation, out);
        for j in &tfj.joins {
            factor_base(&j.relation, out);
        }
    }
    fn set_expr_bases(body: &sast::SetExpr, out: &mut Vec<String>) {
        match body {
            sast::SetExpr::Select(sel) => {
                for tfj in &sel.from {
                    twj_bases(tfj, out);
                }
            }
            sast::SetExpr::SetOperation { left, right, .. } => {
                set_expr_bases(left, out);
                set_expr_bases(right, out);
            }
            sast::SetExpr::Query(q) => query_bases(q, out),
            _ => {}
        }
    }
    fn query_bases(q: &sast::Query, out: &mut Vec<String>) {
        set_expr_bases(&q.body, out);
    }
    fn dedup(mut v: Vec<String>) -> Vec<String> {
        v.sort();
        v.dedup();
        v
    }
    let mut out = Vec::new();
    match stmt {
        sast::Statement::Query(q) => query_bases(q, &mut out),
        sast::Statement::Explain { statement, .. } => {
            out = statement_top_bases(statement);
        }
        sast::Statement::Insert(ins) => {
            if let Some(src) = &ins.source {
                query_bases(src, &mut out);
            }
        }
        _ => {}
    }
    dedup(out)
}

/// `generate_series(lo, hi[, step])` with literal integer bounds becomes
/// a derived `VALUES` table. Table-valued functions in FROM are otherwise
/// unsupported by the planner; pgjdbc's type-cache query
/// (`FROM generate_series(1, array_upper(current_schemas(false), 1))`)
/// needs exactly this. Bounds are capped so adversarial SQL cannot force
/// a huge expansion (non-literal or oversized calls are left to fail in
/// the planner with the usual unsupported error).
pub(super) fn fn_arg_ints(args: &sast::FunctionArguments) -> Option<Vec<i64>> {
    let sast::FunctionArguments::List(list) = args else {
        return None;
    };
    fn_arg_slice_ints(&list.args)
}

pub(super) fn fn_arg_slice_ints(args: &[sast::FunctionArg]) -> Option<Vec<i64>> {
    let mut nums: Vec<i64> = Vec::new();
    for a in args {
        match a {
            sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                nums.push(literal_int(e)?);
            }
            _ => return None,
        }
    }
    Some(nums)
}

pub(super) fn is_sql_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

pub(super) fn skip_ws_comments(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
        } else if bytes[i] == b'-' && bytes.get(i + 1) == Some(&b'-') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
        } else if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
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
        } else {
            break;
        }
    }
    i
}

pub(super) fn read_sql_word(bytes: &[u8], from: usize) -> Option<(usize, usize)> {
    let start = skip_ws_comments(bytes, from);
    let mut i = start;
    while i < bytes.len() && is_sql_word_byte(bytes[i]) {
        i += 1;
    }
    if i > start {
        Some((start, i))
    } else {
        None
    }
}

pub(super) fn sql_word_lower(bytes: &[u8], w: (usize, usize)) -> String {
    String::from_utf8_lossy(&bytes[w.0..w.1]).to_ascii_lowercase()
}

/// Word ranges of window *references* to `name_lower` in `sql`:
/// `OVER name`, the first word inside an `OVER (...)` spec or a
/// `name AS (...)` definition paren (chained named windows), and a
/// bare `AS name` inside a `WINDOW` clause. The definition name
/// itself (`def_name_range`) is excluded. Strings, quoted
/// identifiers and comments are skipped.
pub(super) fn named_window_ref_ranges(
    _sql: &str,
    bytes: &[u8],
    name_lower: &str,
    def_name_range: (usize, usize),
) -> Vec<(usize, usize)> {
    #[derive(Clone, Copy, PartialEq)]
    enum ParenKind {
        Over,
        Def,
        Other,
    }
    let lower = |w: (usize, usize)| sql_word_lower(bytes, w);
    let mut refs = Vec::new();
    let mut stack: Vec<ParenKind> = Vec::new();
    let mut window_stack: Vec<bool> = Vec::new();
    let mut in_window = false;
    let mut last_word: Option<(usize, usize)> = None;
    let mut prev_word: Option<(usize, usize)> = None;
    let mut first_pending = false;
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
                prev_word = None;
                first_pending = false;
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
                prev_word = None;
                first_pending = false;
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
                let kind = if last_word.is_some_and(|w| lower(w) == "over") {
                    ParenKind::Over
                } else if last_word.is_some_and(|w| lower(w) == "as") && prev_word.is_some() {
                    ParenKind::Def
                } else {
                    ParenKind::Other
                };
                stack.push(kind);
                window_stack.push(in_window);
                in_window = false;
                first_pending = true;
                last_word = None;
                prev_word = None;
                i += 1;
            }
            b')' => {
                stack.pop();
                in_window = window_stack.pop().unwrap_or(false);
                first_pending = false;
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
                let lw = lower(w);
                if lw == name_lower && w != def_name_range {
                    // `OVER name` / `AS name`: the word immediately
                    // before the reference is `last_word`.
                    let last_lw = last_word.map(lower);
                    let is_ref = last_lw.as_deref() == Some("over")
                        || (first_pending
                            && matches!(stack.last(), Some(ParenKind::Over | ParenKind::Def)))
                        || (in_window && last_lw.as_deref() == Some("as"));
                    if is_ref {
                        refs.push(w);
                    }
                }
                match lw.as_str() {
                    "window" => in_window = true,
                    "order" | "group" | "limit" | "offset" | "having" | "fetch" | "union"
                    | "intersect" | "except" => in_window = false,
                    _ => {}
                }
                prev_word = last_word;
                last_word = Some(w);
                first_pending = false;
            }
            _ => {
                if !b.is_ascii_whitespace() {
                    last_word = None;
                    prev_word = None;
                    first_pending = false;
                }
                i += 1;
            }
        }
    }
    refs
}

pub(super) fn utf8_len(b: u8) -> usize {
    match b {
        0x00..=0x7f => 1,
        0xc0..=0xdf => 2,
        0xe0..=0xef => 3,
        _ => 4,
    }
}

/// Lowercased final component of an object name (`pg_catalog.foo` -> `foo`).
pub(super) fn object_name_last_lower(name: &sast::ObjectName) -> String {
    match name.0.last() {
        Some(sast::ObjectNamePart::Identifier(id)) => id.value.to_ascii_lowercase(),
        _ => String::new(),
    }
}

pub(crate) fn func_last_name(func: &sast::Function) -> String {
    match func.name.0.last() {
        Some(sast::ObjectNamePart::Identifier(id)) => id.value.to_ascii_lowercase(),
        _ => String::new(),
    }
}

/// `CAST(<v> AS NUMERIC)` over a long literal (the `extract` result
/// shape for whole-unit fields).
pub(super) fn numeric_long_expr(v: i64) -> sast::Expr {
    sast::Expr::Cast {
        kind: sast::CastKind::DoubleColon,
        expr: Box::new(long_literal_expr(v)),
        data_type: sast::DataType::Numeric(sast::ExactNumberInfo::None),
        format: None,
    }
}

pub(super) fn make_call(fname: &str, args: Vec<sast::Expr>) -> sast::Expr {
    sast::Expr::Function(sast::Function {
        name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(sast::Ident::new(
            fname.to_string(),
        ))]),
        args: sast::FunctionArguments::List(sast::FunctionArgumentList {
            args: args
                .into_iter()
                .map(|a| sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(a)))
                .collect(),
            clauses: Vec::new(),
            duplicate_treatment: None,
        }),
        over: None,
        filter: None,
        within_group: Vec::new(),
        null_treatment: None,
        parameters: sast::FunctionArguments::None,
        uses_odbc_syntax: false,
    })
}

pub(super) fn make_one_arg_call(fname: &str, arg: sast::Expr) -> sast::Expr {
    make_call(fname, vec![arg])
}

pub(super) fn make_zero_arg_call(fname: &str) -> sast::Expr {
    sast::Expr::Function(sast::Function {
        name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(sast::Ident::new(
            fname.to_string(),
        ))]),
        args: sast::FunctionArguments::List(sast::FunctionArgumentList {
            args: Vec::new(),
            clauses: Vec::new(),
            duplicate_treatment: None,
        }),
        over: None,
        filter: None,
        within_group: Vec::new(),
        null_treatment: None,
        parameters: sast::FunctionArguments::None,
        uses_odbc_syntax: false,
    })
}

/// `NULL` literal (optionally nested in parentheses).
pub(super) fn is_null_expr(expr: &sast::Expr) -> bool {
    match expr {
        sast::Expr::Nested(inner) => is_null_expr(inner),
        sast::Expr::Value(v) => matches!(v.value, sast::Value::Null),
        _ => false,
    }
}

/// Field name of a dot access (`x` in `(expr).x`).
pub(super) fn dot_field_name(expr: &sast::Expr) -> String {
    match expr {
        sast::Expr::Nested(inner) => dot_field_name(inner),
        sast::Expr::Identifier(id) => id.value.clone(),
        sast::Expr::Value(v) => v.value.clone().into_string().unwrap_or_default(),
        _ => String::new(),
    }
}

/// Effective expression-depth limit (Finding 8): nesting depth of
/// the expression tree, where the left spine of an AND/OR chain does
/// not add depth (flat chains are planned/evaluated iteratively).
/// A chain such as `1+1+...` is not flattened: the planner and evaluator
/// recurse once per link. Debug builds have much larger frames (96 links
/// overflowed a 2 MiB thread stack); release builds were measured to
/// handle 255 links on the same stack. (Set-operation legs were
/// once allowed to 1024 in release; a 1000-leg UNION ALL aborted a
/// tokio worker on its 2 MiB stack - so the
/// leg bound below is now the same in every profile.)
pub(crate) const MAX_EXPR_DEPTH: usize = if cfg!(debug_assertions) { 64 } else { 256 };
/// Absolute nesting limit (counting every AND/OR link), bounding
/// the recursive mut-walker / clone / drop recursions over the AST.
pub(crate) const MAX_EXPR_RAW_DEPTH: usize = 1024;
/// Maximum number of set-operation legs (`UNION`/`EXCEPT`/`INTERSECT`)
/// in one chain: sqlparser builds them left-deep and the planner recurses
/// once per leg, so a longer chain is refused before the AST exists.
pub(crate) const MAX_SET_LEGS: usize = 128;

/// Measured parser-AST cost model for query-shape `VALUES` lists
/// (round 4, B2). A 1M-row single-column list peaks at ~3.3 GB RSS
///,
/// i.e. ~3.3 kB per row/cell for narrow literal rows - the
/// `Vec<Vec<Expr>>` sqlparser AST, which the old flat-plan charge
/// (~40 B/cell) missed entirely. The estimate is
/// `rows * VALUES_AST_BYTES_PER_ROW + atoms_in_rows *
/// VALUES_AST_BYTES_PER_ATOM + atom_text_bytes`.
///
/// Limits-batch (2026-12-17): the per-atom constant is raised from
/// 3072 to 4096 so the *total* peak (AST + flat plan + execution
/// copies coexisting) is covered, not just the AST alone. At the
/// old constants a 1M x 1 list estimated 3.585 GB and was *allowed*
/// under the default 4 GiB per-query budget, allocating its full
/// ~3.3 GB. Now it estimates ~4.6 GB and is refused with `53200`
/// before the AST is built on any host whose default budget is the
/// 4 GiB cap (RAM >= 32 GiB); on a 16 GiB host (2 GiB budget) a 1M
/// list was already refused and ~450k narrow rows still fit.
/// 100k narrow rows (~460 MB estimate) still pass everywhere.
/// The same constants drive the real charge in
/// `plan_values_query` (and `plan_insert`), so the pre-parse
/// refusal and the planning charge agree.
pub(crate) const VALUES_AST_BYTES_PER_ROW: u64 = 512;
pub(crate) const VALUES_AST_BYTES_PER_ATOM: u64 = 4_096;

/// B2 (round 3): refuse an over-cap `VALUES` list from the token
/// stream, BEFORE the parser allocates the row AST. One
/// `VALUES` list may hold at most
/// [`super::plan::MAX_VALUES_ROWS`] rows; the row count is the
/// number of parenthesised groups at the list's own nesting level
/// (commas/expressions inside a row do not count, nested lists
/// inside a row expression are left to the planner's own cap check
/// as a backstop). String literals/comments/quoted identifiers are
/// single `Atom` tokens in this stream and never match. This runs
/// over the already-tokenised shape stream, so it adds no second
/// tokenisation pass; lists over the cap previously allocated
/// ~1.4-3.4 GB of parser/planner rows before the planner refused
/// them with the same `54001` error.
///
/// Round 4: also returns the estimated parser-AST bytes summed
/// over every `VALUES` list in the statement (atoms counted only
/// inside a list's own rows, matching the row-cap scope above), so
/// `Engine::parse_one` can refuse a list whose AST alone would
/// exceed the query memory limit *before* `Parser::parse_sql`
/// builds it.
pub(super) fn check_values_row_cap(toks: &[ShapeTok]) -> Result<u64> {
    let max_rows = super::super::plan::MAX_VALUES_ROWS;
    let mut depth: i64 = 0;
    let mut active = false;
    let mut base: i64 = 0;
    let mut in_row = false;
    let mut rows: usize = 0;
    // AST estimate accumulators, summed over all lists.
    let mut total_rows_all: u64 = 0;
    let mut total_atoms: u64 = 0;
    let mut total_atom_bytes: u64 = 0;
    for (idx, tok) in toks.iter().enumerate() {
        match tok.kind {
            ShapeTokKind::Word => {
                let next_is_row_open = matches!(toks.get(idx + 1), Some(t) if t.text == "(")
                    || (matches!(toks.get(idx + 1), Some(t) if t.kind == ShapeTokKind::Word && t.text.eq_ignore_ascii_case("row"))
                        && matches!(toks.get(idx + 2), Some(t) if t.text == "("));
                if tok.text.eq_ignore_ascii_case("values") && !active {
                    if next_is_row_open {
                        active = true;
                        base = depth;
                        in_row = false;
                        rows = 0;
                    }
                } else if active && !in_row && depth == base {
                    // A keyword at list level (ORDER/UNION/SELECT/...)
                    // ends the list — except `ROW(` of the next row in
                    // the `VALUES ROW(...)` spelling.
                    let is_row_kw = tok.text.eq_ignore_ascii_case("row")
                        && matches!(toks.get(idx + 1), Some(t) if t.text == "(");
                    if !is_row_kw {
                        active = false;
                    }
                }
            }
            ShapeTokKind::Sym => match tok.text {
                "(" => {
                    depth += 1;
                    if active && !in_row && depth == base + 1 {
                        rows += 1;
                        total_rows_all += 1;
                        if rows > max_rows {
                            return Err(Error::StackDepthExceeded(format!(
                                "VALUES list has more than {max_rows} rows (refused before parsing)"
                            )));
                        }
                        in_row = true;
                    }
                }
                ")" => {
                    if active && in_row && depth == base + 1 {
                        in_row = false;
                    }
                    depth -= 1;
                    if active && depth < base {
                        active = false;
                    }
                }
                ";" => active = false,
                _ => {}
            },
            ShapeTokKind::Atom => {
                if active && in_row {
                    total_atoms += 1;
                    total_atom_bytes += tok.text.len() as u64;
                }
            }
        }
    }
    Ok(total_rows_all
        .saturating_mul(VALUES_AST_BYTES_PER_ROW)
        .saturating_add(total_atoms.saturating_mul(VALUES_AST_BYTES_PER_ATOM))
        .saturating_add(total_atom_bytes))
}

/// Information-schema relation names present in [`VIRTUAL_NAMES`].
pub(crate) fn is_information_schema_relation(name: &str) -> bool {
    matches!(
        name,
        "tables"
            | "columns"
            | "schemata"
            | "table_constraints"
            | "key_column_usage"
            | "constraint_column_usage"
            | "referential_constraints"
            | "views"
            | "sequences"
            | "statistics"
            | "routines"
            | "parameters"
            | "check_constraints"
            | "triggers"
    )
}

/// Re-express rows built against `old` schema under `new` schema
/// (matched by column name; columns absent from `old` get the type's
/// BKI-style zero default — bool columns reject NULL in a virtual
/// table, so `false`/`0`/`0.0` stand in, text/timestamp stay NULL).
pub(super) fn reorder_rows(
    old: &[ColumnDef],
    rows: Vec<Vec<Value>>,
    new_schema: &[ColumnDef],
) -> Vec<Vec<Value>> {
    rows.into_iter()
        .map(|row| {
            new_schema
                .iter()
                .map(|c| match old.iter().position(|o| o.name == c.name) {
                    Some(i) => row.get(i).cloned().unwrap_or(Value::Null),
                    None => match c.ty {
                        ColumnType::Bool => Value::Bool(false),
                        ColumnType::Short | ColumnType::Int | ColumnType::Long => Value::Long(0),
                        ColumnType::Real | ColumnType::Float => Value::Float(0.0),
                        ColumnType::Numeric
                        | ColumnType::Symbol
                        | ColumnType::Timestamp
                        | ColumnType::Uuid => Value::Null,
                    },
                })
                .collect()
        })
        .collect()
}

pub(super) fn col(name: &str, ty: ColumnType) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        ty,
        id: 0,
        default: None,
        typmod: -1,
    }
}

pub(super) fn col_t(name: &str, ty: ColumnType, typmod: i32) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        ty,
        id: 0,
        default: None,
        typmod,
    }
}

/// Real PostgreSQL 18 `pg_type.typinput`/`typoutput` OIDs per type OID
/// clients such as asyncpg/pgjdbc compare these
/// against `'boolin'::regproc`-style literals and resolve the function
/// names, so synthetic values break the comparison. Verified against a
/// PG 18.7 oracle (`SELECT typinput::regproc::text, typinput, typoutput
/// FROM pg_type`). Array types share `array_in`/`array_out` (750/751).
pub(super) const PG_TYPE_IO: &[(i64, i64, i64)] = &[
    (16, 1242, 1243),   // bool
    (17, 1244, 31),     // bytea
    (18, 1245, 33),     // "char"
    (19, 34, 35),       // name
    (20, 460, 461),     // int8
    (21, 38, 39),       // int2
    (22, 40, 41),       // int2vector
    (23, 42, 43),       // int4
    (25, 46, 47),       // text
    (26, 1798, 1799),   // oid
    (30, 54, 55),       // oidvector
    (114, 321, 322),    // json
    (700, 200, 201),    // float4
    (701, 214, 215),    // float8
    (869, 910, 911),    // inet
    (1042, 1044, 1045), // bpchar
    (1043, 1046, 1047), // varchar
    (1082, 1084, 1085), // date
    (1083, 1143, 1144), // time
    (1114, 1312, 1313), // timestamp
    (1184, 1150, 1151), // timestamptz
    (1186, 1160, 1161), // interval
    (1266, 1350, 1351), // timetz
    (1700, 1701, 1702), // numeric
    (2950, 2952, 2953), // uuid
    (3802, 3806, 3804), // jsonb
    (705, 109, 110),    // unknown (unknownin/unknownout)
];

pub(super) fn lng(v: i64) -> Value {
    Value::Long(v)
}

pub(super) fn boolean(v: bool) -> Value {
    Value::Bool(v)
}

pub(super) fn nul() -> Value {
    Value::Null
}

pub(super) fn flt(v: f64) -> Value {
    Value::Float(v)
}

pub(super) fn pg_type_name(col: &crate::ColumnDef) -> String {
    match col.pg_type_typmod().0 {
        16 => "bool".into(),
        21 => "int2".into(),
        23 => "int4".into(),
        20 => "int8".into(),
        700 => "float4".into(),
        701 => "float8".into(),
        1043 => "varchar".into(),
        1042 => "bpchar".into(),
        25 => "text".into(),
        1114 => "timestamp".into(),
        1082 => "date".into(),
        1083 => "time".into(),
        1184 => "timestamptz".into(),
        1700 => "numeric".into(),
        2950 => "uuid".into(),
        114 => "json".into(),
        3802 => "jsonb".into(),
        19 => "name".into(),
        22 => "int2vector".into(),
        30 => "oidvector".into(),
        other => format!("_oid_{other}"),
    }
}

pub(super) fn pg_data_type(col: &crate::ColumnDef) -> String {
    // PostgreSQL `information_schema.columns.data_type` is
    // `format_type(atttypid, NULL)`: the undecorated base name, with any
    // typmod carried by the separate precision/length columns (PG16
    // fixture `information_schema.sql`; PG18.7 oracle agrees). Rendering
    // `numeric(786434)`: the raw typmod-minus-4 of
    // `numeric(12,2)` leaked into data_type.
    let (oid, _tm) = col.pg_type_typmod();
    match oid {
        16 => "boolean".into(),
        21 => "smallint".into(),
        23 => "integer".into(),
        20 => "bigint".into(),
        700 => "real".into(),
        701 => "double precision".into(),
        1043 => "character varying".into(),
        1042 => "character".into(),
        25 => "text".into(),
        1114 => "timestamp without time zone".into(),
        1082 => "date".into(),
        1083 => "time without time zone".into(),
        1184 => "timestamp with time zone".into(),
        1700 => "numeric".into(),
        2950 => "uuid".into(),
        114 => "json".into(),
        3802 => "jsonb".into(),
        19 => "name".into(),
        22 => "int2vector".into(),
        30 => "oidvector".into(),
        other => format!(
            "{}{}",
            crate::types::pg_array_elem_name(other)
                .map(|e| format!("{e}[]"))
                .unwrap_or_else(|| format!("_oid_{other}")),
            ""
        ),
    }
}

/// PostgreSQL `information_schema` numeric precision/scale decode for a
/// NUMERIC column typmod (PG16 fixture `_pg_numeric_precision` /
/// `_pg_numeric_scale`): `(precision, scale) = (((tm-4) >> 16) & 0xFFFF,
/// (tm-4) & 0xFFFF)`, both NULL when the typmod is the unconstrained -1.
/// The raw scale field is returned uninterpreted, exactly as PG's view
/// does (a negative declared scale reads back as its stored bit pattern,
/// e.g. 2046 for `numeric(10,-2)` on PG18.7).
pub(super) fn numeric_precision_scale(col: &crate::ColumnDef) -> Option<(i64, i64)> {
    let tm = col.pg_type_typmod().1;
    if tm < 0 {
        return None;
    }
    let v = tm - 4;
    Some((((v >> 16) & 0xFFFF) as i64, (v & 0xFFFF) as i64))
}

pub(super) fn typlen(col: &crate::ColumnDef) -> i64 {
    let (oid, _) = col.pg_type_typmod();
    match oid {
        16 => 1,
        21 => 2,
        23 | 700 | 26 | 4 => 4,
        20 | 701 | 1114 | 1184 | 1083 | 8 => 8,
        1082 => 4,
        19 => 64,
        2950 => 16,
        _ => -1,
    }
}

pub(super) struct UserInfo {
    pub(super) name: String,
    pub(super) oid: i64,
    pub(super) schema: Vec<ColumnDef>,
    pub(super) row_count: usize,
    /// Catalog entry is a materialized view's storage table
    /// (pg_class relkind 'm', pg_matviews row).
    pub(super) is_matview: bool,
    /// pg_class.relispopulated: false for a WITH NO DATA materialized
    /// view, true for every other relation kind.
    pub(super) populated: bool,
}

pub(super) fn gather_users(engine: &crate::Engine, with_stats: bool) -> Vec<UserInfo> {
    let snapshot: Vec<(String, std::sync::Arc<TableHandle>)> = {
        let catalog = match engine.catalog().read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        catalog
            .iter()
            .filter(|(k, _)| {
                !is_virtual_name(k.as_str())
                    && !super::super::matview::is_matview_staging(k.as_str())
            })
            .map(|(k, v)| (k.clone(), std::sync::Arc::clone(v)))
            .collect()
    };
    let oid_map = assign_user_oids(&snapshot.iter().map(|(n, _)| n.clone()).collect::<Vec<_>>());
    snapshot
        .into_iter()
        .map(|(key, handle)| {
            // Materialized views: the catalog key is the logical
            // name while the handle still carries the staging
            // physical name — catalogs must show the logical name.
            // `def.name` preserves quoted/mixed-case spelling.
            let mv_def = engine.matview_def(&key);
            let is_matview = mv_def.is_some();
            let name = match &mv_def {
                Some(def) => def.name.clone(),
                None => handle.name().to_string(),
            };
            UserInfo {
                // `n_live_tup` is a logical estimate: undo the correction from
                // rolled-back non-tx DML while the physical row
                // count reflects those applied statements.
                // `with_stats=false` (parameter-type inference on the
                // per-Parse hot path) skips `row_count_total`, which on
                // disk tables opens a snapshot per date partition —
                // milliseconds of file I/O per parameterized statement.
                // Inference only needs names/schemas; the catalog
                // builder keeps real counts.
                row_count: {
                    if with_stats {
                        let adj = handle.table_stats().live_adjust();
                        let live = handle.row_count_total() as i64 + adj;
                        live.max(0) as usize
                    } else {
                        0
                    }
                },
                schema: handle.schema().to_vec(),
                // The catalog key is lowercased; the handle keeps the exact
                // spelling (quoted mixed-case identifiers retain their case).
                oid: oid_map
                    .get(&name.to_ascii_lowercase())
                    .copied()
                    .unwrap_or(0),
                name,
                is_matview,
                populated: mv_def.as_ref().is_none_or(|def| def.populated),
            }
        })
        .collect()
}

/// Refresh virtual catalog tables when `sql` likely references them.
/// Cheap no-op otherwise (substring scan of the SQL text). On a
/// refresh, returns the merged snapshot (database ids + detached
/// catalog overlay) the executing query must resolve symbols
/// against; `Ok(None)` = no catalog involved, use a fresh database
/// snapshot.
pub(crate) fn maybe_refresh(
    engine: &crate::Engine,
    sql: &str,
) -> Result<Option<std::sync::Arc<SymSnapshot>>> {
    let lower = sql.to_ascii_lowercase();
    let needs = lower.contains("pg_")
        || lower.contains("information_schema")
        || lower.contains("pgcatalog")
        || lower.contains("esuyo_replication")
        || sql_mentions_bare_catalog(&lower);
    if !needs {
        return Ok(None);
    }
    refresh(engine).map(Some)
}

fn sql_mentions_bare_catalog(lower: &str) -> bool {
    // `tables` / `columns` / `schemata` as bare relations are common in
    // information_schema queries written without the schema qualifier.
    // A cheap word-boundary-ish scan avoids refreshing on every query
    // that merely contains those substrings inside longer identifiers
    // is not attempted; refreshing is idempotent anyway.
    [
        "from tables",
        "from columns",
        "from schemata",
        "join tables",
        "join columns",
        "from sequences",
        "from table_constraints",
        "from key_column_usage",
        "from pg_stat_activity",
        "from pg_stat_user_tables",
        "from pg_stat_database",
        "from pg_stat_statements",
        "from pg_locks",
        "from esuyo_table_info",
    ]
    .iter()
    .any(|p| lower.contains(p))
}

fn refresh(engine: &crate::Engine) -> Result<std::sync::Arc<SymSnapshot>> {
    let users = gather_users(engine, true);
    let user_names: HashSet<String> = users.iter().map(|u| u.name.clone()).collect();
    let defs = build_virtual_defs(engine, &users);
    // Catalog strings intern into a DETACHED overlay arena, never
    // into the engine's real dictionary (logged-seal problem 1):
    // query-driven interning used to append catalog strings (type
    // names like `name`, column names like `relname`) to this node's
    // dictionary only, so later DATA symbols got different ids here
    // than on other nodes — changing the sealed row order BY symbol
    // id and fencing replicated DELETEs. Strings already in the
    // database dictionary keep their database id; the rest live in
    // the overlay and surface in the returned merged snapshot at
    // `base_len + overlay_idx`, which is the ONLY snapshot this
    // query may resolve/render symbols through.
    let base = engine.symbol_snapshot();
    let base_len = base.base_len();
    let base_shared = base.shared_arena();
    let overlay = std::sync::Arc::new(crate::symbol::SharedSymbols::new());
    let overlay_for_intern = std::sync::Arc::clone(&overlay);
    let intern = |s: &str| -> Result<u32> {
        if let Some(idx) = base_shared.resolve_within(s, base_len) {
            return Ok(idx);
        }
        let rel = overlay_for_intern.intern(s)?;
        u32::try_from(base_len)
            .ok()
            .and_then(|base| base.checked_add(rel))
            .ok_or_else(|| {
                Error::InvalidSymbol("symbol dictionary exceeds u32 indexes".to_string())
            })
    };
    let mut handles: Vec<(String, std::sync::Arc<TableHandle>)> = Vec::new();
    for (name, schema, rows) in defs {
        if user_names.contains(&name) {
            continue; // a user table with this name wins
        }
        let handle = TableHandle::virtual_mem(name.clone(), schema, rows, intern)?;
        handles.push((name, handle));
    }
    {
        let mut catalog = match engine.catalog().write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        for (name, handle) in handles {
            catalog.insert(name, handle);
        }
    }
    Ok(std::sync::Arc::new(SymSnapshot::merged(
        base_shared,
        base_len,
        overlay,
    )))
}

pub(super) type VDef = (String, Vec<ColumnDef>, Vec<Vec<Value>>);

/// All declared constraints, read from the table handles rather than
/// guessed from column types. Empty until the keyed-table branch calls
/// `TableHandle::set_constraints` (see `catalog_meta` module docs).
/// SQL text of a column's volatile expression default (stored in the
/// table's enforcement state), for `pg_attribute.atthasdef` /
/// `.attmissingval` and `information_schema.columns.column_default`.
pub(super) fn expr_column_default(
    engine: &crate::Engine,
    table: &str,
    col: &str,
) -> Option<String> {
    let cat = engine
        .catalog()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (_, handle) = cat.iter().find(|(n, _)| *n == table)?;
    let state = handle.enforcement();
    let id = handle
        .schema()
        .iter()
        .find(|c| c.name == col)
        .map(|c| c.id)?;
    state
        .expr_defaults
        .iter()
        .find(|(i, _)| *i == id)
        .map(|(_, sql)| sql.clone())
}

/// SQL text of a column's GENERATED ALWAYS AS (...) STORED expression
/// (stored in the table's enforcement state), for pg_attribute,
/// pg_attrdef and information_schema.columns.
pub(super) fn expr_generated(engine: &crate::Engine, table: &str, col: &str) -> Option<String> {
    let cat = engine
        .catalog()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (_, handle) = cat.iter().find(|(n, _)| *n == table)?;
    let state = handle.enforcement();
    let id = handle
        .schema()
        .iter()
        .find(|c| c.name == col)
        .map(|c| c.id)?;
    state
        .generated
        .iter()
        .find(|(i, _)| *i == id)
        .map(|(_, sql)| sql.clone())
}

pub(super) fn all_constraints(
    engine: &crate::Engine,
) -> Vec<super::super::catalog_meta::TableConstraint> {
    use super::super::catalog_meta::TableConstraint;
    let catalog = engine
        .catalog()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut out: Vec<TableConstraint> = Vec::new();
    for (name, handle) in catalog.iter() {
        if is_virtual_name(name) {
            continue;
        }
        out.extend(handle.constraints());
        let state = handle.enforcement();
        // Declared CHECK constraints (named, with their column list)
        // live in the table's enforcement state.
        for check in &state.checks {
            let mut tc = super::super::catalog_meta::TableConstraint::new(
                handle.name().to_string(),
                super::super::catalog_meta::ConstraintKind::Check,
                check.columns.clone(),
            );
            tc.name = check.name.clone();
            out.push(tc);
        }
        // PostgreSQL 18 exposes NOT NULL as a named constraint
        // (`<table>_<col>_not_null`, contype 'n'). Esuyo tracks NOT
        // NULL columns in the enforcement state (explicit NOT NULL,
        // PRIMARY KEY columns and SERIAL columns).
        let mut nn_ids: Vec<u32> = state.not_null.clone();
        for def in handle.schema() {
            if matches!(def.default, Some(ColumnDefault::NextVal(_))) && !nn_ids.contains(&def.id) {
                nn_ids.push(def.id);
            }
        }
        for id in nn_ids {
            if let Some(def) = handle.schema().iter().find(|c| c.id == id) {
                out.push(TableConstraint::new(
                    handle.name().to_string(),
                    super::super::catalog_meta::ConstraintKind::NotNull,
                    vec![def.name.clone()],
                ));
            }
        }
        // Keyed tables (PRIMARY KEY): the key is engine metadata, so the
        // constraint views report it without a separate hook call.
        if handle.is_keyed()
            && !out.iter().any(|c| {
                c.table == handle.name()
                    && c.kind == super::super::catalog_meta::ConstraintKind::PrimaryKey
            })
        {
            let mut tc = TableConstraint::new(
                handle.name().to_string(),
                super::super::catalog_meta::ConstraintKind::PrimaryKey,
                handle.primary_key().to_vec(),
            );
            if let Some(n) = &state.pk_name {
                tc.name = n.clone();
            }
            out.push(tc);
        }
        // Declared UNIQUE constraints live in the enforcement state
        // (enforcement itself rides the same-named secondary unique
        // index).
        for u in &state.uniques {
            if !out.iter().any(|c| {
                c.table == handle.name()
                    && c.name == u.name
                    && c.kind == super::super::catalog_meta::ConstraintKind::Unique
            }) {
                out.push(TableConstraint {
                    table: handle.name().to_string(),
                    name: u.name.clone(),
                    kind: super::super::catalog_meta::ConstraintKind::Unique,
                    columns: u.columns.clone(),
                    ref_table: None,
                    ref_columns: Vec::new(),
                });
            }
        }
    }
    out.sort_by(|a, b| a.table.cmp(&b.table).then(a.name.cmp(&b.name)));
    out
}

/// Best-effort output columns of a user view, obtained by planning its
/// defining query (N6: view columns must appear in `pg_attribute` and
/// `information_schema.columns`). Returns an empty list on any error or
/// when the view is not a plain SELECT; a recursion guard prevents a view
/// that selects from a virtual catalog from recursing into catalog
/// construction forever.
pub(super) fn view_output_columns(engine: &crate::Engine, name: &str) -> Vec<(String, SqlType)> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static DEPTH: AtomicUsize = AtomicUsize::new(0);
    if DEPTH.fetch_add(1, Ordering::SeqCst) > 0 {
        DEPTH.fetch_sub(1, Ordering::SeqCst);
        return Vec::new();
    }
    let result = (|| {
        let sql = engine.view_query(name)?;
        let (stmt, extras) = parse_one_with_params(engine, &sql, &[], &[]).ok()?;
        if !matches!(stmt, sast::Statement::Query(_)) {
            return None;
        }
        let cursor = std::sync::Arc::new(std::sync::Mutex::new(
            super::super::ts_syntax::TsCursor::new(extras),
        ));
        let plan = super::super::plan::plan_statement(engine, &stmt, cursor).ok()?;
        let LogicalPlan::Select(q) = plan else {
            return None;
        };
        Some(
            q.output_names()
                .into_iter()
                .zip(q.output_types())
                .collect::<Vec<_>>(),
        )
    })();
    DEPTH.fetch_sub(1, Ordering::SeqCst);
    result.unwrap_or_default()
}

pub(super) fn constraint_identity_parts(
    c: &super::super::catalog_meta::TableConstraint,
) -> Vec<String> {
    vec![
        c.table.clone(),
        c.name.clone(),
        c.kind.pg_code().to_string(),
        c.columns.join(","),
        c.ref_table.clone().unwrap_or_default(),
        c.ref_columns.join(","),
    ]
}

/// Identity parts of a secondary index (the assignment key and the
/// `synthetic_oid` input, kept in one place so every consumer —
/// `pg_class`, `pg_index`, the definition registry and OID-based
/// size lookups — agrees on the same object).
pub(super) fn secondary_index_parts_of(
    index: &std::sync::Arc<super::super::indexes::SecondaryIndex>,
) -> Vec<String> {
    vec![
        index.def.name.clone(),
        index.def.table.clone(),
        index.def.columns.join(","),
        index.def.unique.to_string(),
    ]
}
