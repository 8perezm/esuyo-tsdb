use super::*;

// ---------------------------------------------------------------------------
// asyncpg codec introspection (`INTRO_LOOKUP_TYPES`, #665)
//
// When a statement's ParameterDescription (or a result column) reports a
// type OID asyncpg has no built-in codec for — e.g. `int4[]` (1007) from
// `a = ANY($1)` — asyncpg runs its type-info lookup before executing:
//
//   WITH RECURSIVE typeinfo_tree(oid, ns, name, kind, basetype, elemtype,
//       elemdelim, range_subtype, attrtypoids, attrnames, depth) AS (
//     SELECT ... FROM (SELECT t.oid, ..., CASE WHEN t.typtype = 'd' THEN
//         (WITH RECURSIVE typebases ... ) ... END AS basetype, ...
//       FROM pg_catalog.pg_type t ... ) ti
//     WHERE ti.oid = any($1::oid[])
//     UNION ALL ... recursion over elemtype/attrtypoids/range_subtype/basetype
//   )
//   SELECT DISTINCT *, basetype::regtype::text AS basetype_name, ...
//   FROM typeinfo_tree ORDER BY depth DESC
//
// The planner cannot run it: the CASE scalar subqueries are correlated
// (and contain their own WITH RECURSIVE) and the outer CTE is recursive.
// General correlated subqueries / recursive CTEs are far larger than this
// one shape, so the recognised query is answered directly here from the
// same virtual-catalog rows (`pg_type` / `pg_namespace` / `pg_class` /
// `pg_attribute` / `pg_range`) the SQL would read in PostgreSQL,
// reproducing the query's semantics exactly for the rows this catalog
// publishes (all built-in types are `typtype = 'b'`; domains, composites
// and ranges are still computed from the catalog rows when present).
// Recognition is exact-text (#665 round 2): only the two statement texts
// asyncpg 0.32 sends (server >= 14 and pre-14 variants, whitespace
// normalised) are answered here; any difference — an added conjunct, a
// changed projection, a look-alike CTE — falls through to the normal
// parse/rewrite/plan path unchanged.
// ---------------------------------------------------------------------------

/// Column names of the introspection result, in order (the outer
/// `SELECT DISTINCT *, ..._name` projection).
pub(super) const ASYNCPG_INTRO_COLUMNS: [&str; 14] = [
    "oid",
    "ns",
    "name",
    "kind",
    "basetype",
    "elemtype",
    "elemdelim",
    "range_subtype",
    "attrtypoids",
    "attrnames",
    "depth",
    "basetype_name",
    "elemtype_name",
    "range_subtype_name",
];

/// Declared types for the *Describe* (Prepared) result columns: PostgreSQL
/// reports oid(26), name(19), "char"(18), oid[](1028), text[](1009),
/// int4(23) and text(25) for these columns.
fn intro_describe_types() -> [SqlType; 14] {
    [
        SqlType::Long,              // oid: wire_oid_for_column("oid") -> 26
        SqlType::TypedText(19, -1), // ns (name)
        SqlType::TypedText(19, -1), // name
        SqlType::TypedText(18, -1), // kind ("char")
        SqlType::TypedText(26, -1), // basetype (oid)
        SqlType::TypedText(26, -1), // elemtype (oid)
        SqlType::TypedText(18, -1), // elemdelim ("char")
        SqlType::TypedText(26, -1), // range_subtype (oid)
        SqlType::Array(1028),       // attrtypoids (oid[])
        SqlType::Array(1009),       // attrnames (text[])
        SqlType::Int,               // depth (int4)
        SqlType::Text,              // basetype_name
        SqlType::Text,              // elemtype_name
        SqlType::Text,              // range_subtype_name
    ]
}

pub(super) fn asyncpg_intro_result_columns() -> Vec<ResultColumnDesc> {
    ASYNCPG_INTRO_COLUMNS
        .iter()
        .zip(intro_describe_types())
        .map(|(name, ty)| ResultColumnDesc {
            name: name.to_string(),
            ty,
        })
        .collect()
}

/// Whitespace normalisation for the exact-text comparison: trim, collapse
/// whitespace runs to one space, strip one trailing `;`. Case and every
/// other character must match the recognised text exactly.
fn normalize_ws(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut pending_space = false;
    for c in s.chars() {
        if c.is_whitespace() {
            pending_space = !out.is_empty();
        } else {
            if pending_space {
                out.push(' ');
                pending_space = false;
            }
            out.push(c);
        }
    }
    let trimmed = out.trim_end();
    match trimmed.strip_suffix(';') {
        Some(stripped) => stripped.trim_end().to_string(),
        None => trimmed.to_string(),
    }
}

/// Whether `sql` is exactly asyncpg's `INTRO_LOOKUP_TYPES` introspection
/// statement (either the >= 14 or the pre-14 variant asyncpg 0.32 sends),
/// up to whitespace normalisation. Anything else — including queries that
/// merely contain the asyncpg marker names — returns false and takes the
/// normal planner path (#665 round 2).
pub(super) fn is_asyncpg_intro_query(sql: &str) -> bool {
    // Cheap gates first: both asyncpg variants start with WITH RECURSIVE
    // and are ~6.5-6.8 KB long, so the common SELECT/INSERT/UPDATE shapes
    // this is consulted on (every Parse/Describe/Execute) pay one 4-byte
    // prefix compare and a length check.
    let trimmed = sql.trim_start();
    if trimmed.len() < 4 || !trimmed.as_bytes()[..4].eq_ignore_ascii_case(b"with") {
        return false;
    }
    if !(1000..=20_000).contains(&sql.len()) {
        return false;
    }
    let normalized = normalize_ws(sql);
    normalized == super::asyncpg_intro_texts::INTRO14_NORMALIZED
        || normalized == super::asyncpg_intro_texts::INTRO13_NORMALIZED
}

/// The requested type OIDs from the bound `$1` parameter: a Postgres
/// array-text value (`{1007,23}`) from a binary/text oid[] bind, a single
/// integer, or NULL (no rows, as `oid = ANY(NULL)` matches nothing).
fn intro_param_oids(value: &Value) -> Vec<i64> {
    match value {
        Value::Null => Vec::new(),
        Value::Long(v) => vec![*v],
        Value::Text(s) => {
            let mut out = Vec::new();
            for tok in s.split(|c: char| c == ',' || c == '{' || c == '}' || c.is_whitespace()) {
                let tok = tok.trim().trim_matches('"');
                if tok.is_empty() || tok.eq_ignore_ascii_case("NULL") {
                    continue;
                }
                if let Ok(n) = tok.parse::<i64>() {
                    out.push(n);
                }
            }
            out
        }
        other => other
            .to_text()
            .map(|s| intro_param_oids(&Value::Text(s)))
            .unwrap_or_default(),
    }
}

fn cell_long(row: &[Value], idx: usize) -> Option<i64> {
    match row.get(idx) {
        Some(Value::Long(v)) => Some(*v),
        Some(Value::Text(s)) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn cell_text(row: &[Value], idx: usize) -> Option<String> {
    match row.get(idx) {
        Some(Value::Text(s)) => Some(s.clone()),
        Some(Value::Long(v)) => Some(v.to_string()),
        _ => None,
    }
}

fn col_index(schema: &[ColumnDef], name: &str) -> Option<usize> {
    schema.iter().position(|c| c.name == name)
}

fn quote_array_elem(s: &str) -> String {
    let needs = s.is_empty()
        || s.eq_ignore_ascii_case("NULL")
        || s.chars()
            .any(|c| matches!(c, ',' | '{' | '}' | '"' | '\\') || c.is_whitespace());
    if needs {
        format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
    } else {
        s.to_string()
    }
}

/// `oid::regtype::text` as PostgreSQL renders it: NULL stays NULL and
/// OID 0 renders as `-` (the empty-type marker), everything else is
/// `format_type(oid, -1)`.
fn regtype_text(oid: Option<i64>) -> Value {
    match oid {
        None => Value::Null,
        Some(0) => Value::Text("-".to_string()),
        Some(o) => Value::Text(crate::sql::expr::format_type_with_typmod(o, -1)),
    }
}

#[derive(Clone)]
struct TypeInfo {
    oid: i64,
    ns: String,
    name: String,
    kind: String,
    basetype: Option<i64>,
    elemtype: i64,
    elemdelim: Option<String>,
    range_subtype: Option<i64>,
    attrtypoids: Option<Vec<i64>>,
    attrnames: Option<Vec<String>>,
}

/// Answer the recognised introspection query for the requested OIDs.
pub(super) fn asyncpg_intro_execute(engine: &crate::Engine, param: &Value) -> Result<QueryResult> {
    let requested = intro_param_oids(param);
    let users = super::core::gather_users(engine, true);
    let defs = build_virtual_defs(engine, &users);
    let find = |name: &str| defs.iter().find(|(n, _, _)| n == name);

    // Namespace oid -> nspname (the inner typeinfo SELECT joins it).
    let mut namespaces: std::collections::HashMap<i64, String> = std::collections::HashMap::new();
    if let Some((_, schema, rows)) = find("pg_namespace") {
        if let (Some(oi), Some(ni)) = (col_index(schema, "oid"), col_index(schema, "nspname")) {
            for row in rows {
                if let (Some(oid), Some(ns)) = (cell_long(row, oi), cell_text(row, ni)) {
                    namespaces.insert(oid, ns);
                }
            }
        }
    }

    let (_, type_schema, type_rows) = find("pg_type").ok_or_else(|| {
        Error::TypeError("asyncpg introspection: pg_type catalog missing".to_string())
    })?;
    let c_oid = col_index(type_schema, "oid").unwrap_or(0);
    let c_name = col_index(type_schema, "typname").unwrap_or(1);
    let c_ns = col_index(type_schema, "typnamespace").unwrap_or(2);
    let c_len = col_index(type_schema, "typlen").unwrap_or(4);
    let c_kind = col_index(type_schema, "typtype").unwrap_or(6);
    let c_delim = col_index(type_schema, "typdelim").unwrap_or(10);
    let c_elem = col_index(type_schema, "typelem").unwrap_or(12);
    let c_base = col_index(type_schema, "typbasetype").unwrap_or(24);

    // Raw pg_type rows by oid, for the domain-base walk and elem joins.
    let mut raw_by_oid: std::collections::HashMap<i64, &Vec<Value>> =
        std::collections::HashMap::new();
    for row in type_rows {
        if let Some(oid) = cell_long(row, c_oid) {
            raw_by_oid.insert(oid, row);
        }
    }
    // Deepest non-zero base type, following the query's `typebases`
    // recursive CTE literally (stop when the next base is 0 / missing).
    let basetype_of = |oid: i64, raw_by_oid: &std::collections::HashMap<i64, &Vec<Value>>| {
        // `typebases` emits the first non-zero base and recurses only
        // while the next base is non-zero, so the answer is the deepest
        // non-zero base on the chain (or 0 when the first base is 0).
        let mut deepest = raw_by_oid.get(&oid).and_then(|r| cell_long(r, c_base));
        let mut cur = deepest;
        let mut hops = 0;
        while let Some(base) = cur {
            if base == 0 || hops >= 64 {
                break;
            }
            deepest = Some(base);
            cur = raw_by_oid.get(&base).and_then(|r| cell_long(r, c_base));
            hops += 1;
        }
        deepest
    };

    // pg_range lookups (rngtypid and rngmultitypid), when the catalog
    // publishes any rows.
    let mut range_sub: std::collections::HashMap<i64, i64> = std::collections::HashMap::new();
    let mut multirange_sub: std::collections::HashMap<i64, i64> = std::collections::HashMap::new();
    if let Some((_, schema, rows)) = find("pg_range") {
        let ci = col_index(schema, "rngtypid");
        let cs = col_index(schema, "rngsubtype");
        let cm = col_index(schema, "rngmultitypid");
        if let (Some(ci), Some(cs)) = (ci, cs) {
            for row in rows {
                if let (Some(t), Some(s)) = (cell_long(row, ci), cell_long(row, cs)) {
                    range_sub.insert(t, s);
                }
                if let (Some(m), Some(s)) = (cm.and_then(|m| cell_long(row, m)), cell_long(row, cs))
                {
                    multirange_sub.insert(m, s);
                }
            }
        }
    }

    // Composite attribute lists: reltype (pg_class) -> ordered atttypids /
    // attnames from pg_attribute, mirroring the CASE subqueries.
    let mut composite_attrs: std::collections::HashMap<i64, (Vec<i64>, Vec<String>)> =
        std::collections::HashMap::new();
    if let (Some((_, c_schema, c_rows)), Some((_, a_schema, a_rows))) =
        (find("pg_class"), find("pg_attribute"))
    {
        let c_oid_i = col_index(c_schema, "oid");
        let c_reltype_i = col_index(c_schema, "reltype");
        let a_relid = col_index(a_schema, "attrelid");
        let a_name = col_index(a_schema, "attname");
        let a_num = col_index(a_schema, "attnum");
        let a_typ = col_index(a_schema, "atttypid");
        let a_drop = col_index(a_schema, "attisdropped");
        if let (Some(co), Some(cr), Some(ar), Some(an), Some(am), Some(at), Some(ad)) =
            (c_oid_i, c_reltype_i, a_relid, a_name, a_num, a_typ, a_drop)
        {
            let mut reltype_of_rel: std::collections::HashMap<i64, i64> =
                std::collections::HashMap::new();
            for row in c_rows {
                if let (Some(o), Some(t)) = (cell_long(row, co), cell_long(row, cr)) {
                    if t != 0 {
                        reltype_of_rel.insert(o, t);
                    }
                }
            }
            let mut per_rel: std::collections::HashMap<i64, Vec<(i64, i64, String)>> =
                std::collections::HashMap::new();
            for row in a_rows {
                let dropped = matches!(row.get(ad), Some(Value::Bool(true)));
                if dropped {
                    continue;
                }
                let (Some(rel), Some(num), Some(typ)) =
                    (cell_long(row, ar), cell_long(row, am), cell_long(row, at))
                else {
                    continue;
                };
                if num <= 0 {
                    continue;
                }
                let name = cell_text(row, an).unwrap_or_default();
                per_rel.entry(rel).or_default().push((num, typ, name));
            }
            for (rel, mut attrs) in per_rel {
                if let Some(reltype) = reltype_of_rel.get(&rel) {
                    attrs.sort_by_key(|(num, _, _)| *num);
                    composite_attrs.insert(
                        *reltype,
                        (
                            attrs.iter().map(|a| a.1).collect(),
                            attrs.into_iter().map(|a| a.2).collect(),
                        ),
                    );
                }
            }
        }
    }

    // The inner `typeinfo` projection for every published pg_type row.
    let mut info_by_oid: std::collections::HashMap<i64, TypeInfo> =
        std::collections::HashMap::new();
    for row in type_rows {
        let (Some(oid), Some(ns_oid)) = (cell_long(row, c_oid), cell_long(row, c_ns)) else {
            continue;
        };
        // INNER JOIN pg_namespace: a row without a namespace never
        // appears in the typeinfo projection.
        let Some(ns) = namespaces.get(&ns_oid).cloned() else {
            continue;
        };
        let name = cell_text(row, c_name).unwrap_or_default();
        let kind = cell_text(row, c_kind).unwrap_or_default();
        let elemtype = cell_long(row, c_elem).unwrap_or(0);
        let typlen = cell_long(row, c_len).unwrap_or(0);
        // LEFT JOIN elem type for the delimiter (only variable-width
        // types with a non-zero elem type join).
        let elemdelim = if typlen == -1 && elemtype != 0 {
            raw_by_oid
                .get(&elemtype)
                .and_then(|r| cell_text(r, c_delim))
        } else {
            None
        };
        let basetype = if kind == "d" {
            basetype_of(oid, &raw_by_oid)
        } else {
            None
        };
        let range_subtype = range_sub
            .get(&oid)
            .copied()
            .or_else(|| multirange_sub.get(&oid).copied());
        let (attrtypoids, attrnames) = if kind == "c" {
            match composite_attrs.get(&oid) {
                Some((typs, names)) if !typs.is_empty() => {
                    (Some(typs.clone()), Some(names.clone()))
                }
                _ => (None, None),
            }
        } else {
            (None, None)
        };
        info_by_oid.insert(
            oid,
            TypeInfo {
                oid,
                ns,
                name,
                kind,
                basetype,
                elemtype,
                elemdelim,
                range_subtype,
                attrtypoids,
                attrnames,
            },
        );
    }

    // Recursive expansion, level by level (the working-table semantics
    // of the UNION ALL CTE): level 0 is the requested set, each next
    // level is the dependency set of the previous one. A type reachable
    // at two different depths appears at both, as in PostgreSQL.
    let mut rows: Vec<Vec<Value>> = Vec::new();
    let mut seen: std::collections::HashSet<(i64, i64)> = std::collections::HashSet::new();
    let mut current: Vec<i64> = Vec::new();
    for oid in &requested {
        if info_by_oid.contains_key(oid) && !current.contains(oid) {
            current.push(*oid);
        }
    }
    let mut depth: i64 = 0;
    while !current.is_empty() && depth <= 32 && rows.len() <= 100_000 {
        let mut next: Vec<i64> = Vec::new();
        for oid in &current {
            if !seen.insert((*oid, depth)) {
                continue;
            }
            let info = &info_by_oid[oid];
            rows.push(vec![
                lng(info.oid),
                Value::Text(info.ns.clone()),
                Value::Text(info.name.clone()),
                Value::Text(info.kind.clone()),
                info.basetype.map(lng).unwrap_or_else(|| Value::Null),
                lng(info.elemtype),
                info.elemdelim
                    .clone()
                    .map(Value::Text)
                    .unwrap_or(Value::Null),
                info.range_subtype.map(lng).unwrap_or_else(|| Value::Null),
                match &info.attrtypoids {
                    Some(typs) => Value::Text(format!(
                        "{{{}}}",
                        typs.iter()
                            .map(|t| t.to_string())
                            .collect::<Vec<_>>()
                            .join(",")
                    )),
                    None => Value::Null,
                },
                match &info.attrnames {
                    Some(names) => Value::Text(format!(
                        "{{{}}}",
                        names
                            .iter()
                            .map(|n| quote_array_elem(n))
                            .collect::<Vec<_>>()
                            .join(",")
                    )),
                    None => Value::Null,
                },
                lng(depth),
                regtype_text(info.basetype),
                regtype_text(Some(info.elemtype)),
                regtype_text(info.range_subtype),
            ]);
            // Dependencies of this type (the recursive term's WHERE).
            let mut push_dep = |dep: i64| {
                if dep != 0 && info_by_oid.contains_key(&dep) && !next.contains(&dep) {
                    next.push(dep);
                }
            };
            push_dep(info.elemtype);
            if let Some(deps) = &info.attrtypoids {
                for dep in deps.clone() {
                    push_dep(dep);
                }
            }
            if let Some(dep) = info.range_subtype {
                push_dep(dep);
            }
            if let Some(dep) = info.basetype {
                push_dep(dep);
            }
        }
        current = next;
        depth += 1;
    }
    // ORDER BY depth DESC (stable: discovery order within a depth).
    rows.sort_by(|a, b| {
        cell_long(b, 10)
            .unwrap_or(0)
            .cmp(&cell_long(a, 10).unwrap_or(0))
    });

    // Row types: oid-typed columns keep a Long backing (binary wire
    // encoding is 4-byte when the field OID is 26) and carry the OID
    // through `column_oids`; the Describe shapes above agree with them.
    let row_types: [SqlType; 14] = [
        SqlType::Long,
        SqlType::TypedText(19, -1),
        SqlType::TypedText(19, -1),
        SqlType::TypedText(18, -1),
        SqlType::Long,
        SqlType::Long,
        SqlType::TypedText(18, -1),
        SqlType::Long,
        SqlType::Array(1028),
        SqlType::Array(1009),
        SqlType::Int,
        SqlType::Text,
        SqlType::Text,
        SqlType::Text,
    ];
    let mut rs = crate::sql::value::ResultSet::from_rows(
        ASYNCPG_INTRO_COLUMNS
            .iter()
            .map(|c| c.to_string())
            .collect(),
        &row_types,
        rows,
    )?;
    rs.column_oids = ASYNCPG_INTRO_COLUMNS
        .iter()
        .enumerate()
        .map(|(i, _)| match i {
            0 | 4 | 5 | 7 => Some(26),
            _ => None,
        })
        .collect();
    Ok(QueryResult::Rows(rs))
}
