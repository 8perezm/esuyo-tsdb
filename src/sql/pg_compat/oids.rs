use super::*;

// PostgreSQL type OIDs used as substitution hints.
pub(super) const OID_BOOL: u32 = 16;
pub(super) const OID_INT2: u32 = 21;
pub(super) const OID_INT4: u32 = 23;
pub(super) const OID_INT8: u32 = 20;
#[allow(dead_code)]
pub(super) const OID_OID: u32 = 26;
pub(super) const OID_FLOAT4: u32 = 700;
pub(super) const OID_FLOAT8: u32 = 701;
pub(super) const OID_TEXT: u32 = 25;
pub(super) const OID_VARCHAR: u32 = 1043;
pub(super) const OID_BPCHAR: u32 = 1042;
pub(super) const OID_TIMESTAMP: u32 = 1114;
pub(super) const OID_TIMESTAMPTZ: u32 = 1184;
pub(super) const OID_DATE: u32 = 1082;
pub(super) const OID_TIME: u32 = 1083;
pub(super) const OID_INTERVAL: u32 = 1186;
pub(super) const OID_NUMERIC: u32 = 1700;
pub(super) const OID_UUID: u32 = 2950;

pub(super) fn is_int_oid(oid: Option<u32>) -> bool {
    matches!(
        oid,
        Some(OID_INT2) | Some(OID_INT4) | Some(OID_INT8) | Some(OID_OID)
    )
}

pub(super) fn is_float_oid(oid: Option<u32>) -> bool {
    matches!(oid, Some(OID_FLOAT4) | Some(OID_FLOAT8))
}

pub(super) fn is_text_oid(oid: Option<u32>) -> bool {
    matches!(
        oid,
        Some(OID_TEXT) | Some(OID_VARCHAR) | Some(OID_BPCHAR) | Some(19)
    )
}

pub(super) fn is_ts_oid(oid: Option<u32>) -> bool {
    matches!(
        oid,
        Some(OID_TIMESTAMP) | Some(OID_TIMESTAMPTZ) | Some(OID_DATE)
    )
}

/// User-table OIDs are derived from a stable FNV-1a hash of the table
/// name into `[USER_OID_BASE, USER_OID_BASE + USER_OID_RANGE)`, with
/// linear probing (in sorted-name order) to resolve collisions within
/// the current table set. A table's oid therefore stays the same while
/// it exists, regardless of other tables being created/dropped, and
/// always fits in an unsigned 32-bit PostgreSQL oid. The range avoids
/// built-in type oids (< 16384), namespace oids (11 / 2200 / 16385),
/// the `pg_database` oid (16384) and the virtual-catalog range
/// (100000+). `0` denotes an unknown table.
pub(crate) const USER_OID_BASE: i64 = 20_000;
pub(super) const USER_OID_RANGE: i64 = 80_000;

pub(super) fn fnv1a_oid(name: &str) -> i64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in name.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    USER_OID_BASE + (h % USER_OID_RANGE as u64) as i64
}

/// Overflow segments for the probed OID classes below. Each class
/// keeps its historical primary range (so a non-colliding object's
/// OID is unchanged) and, only when probing wraps a full primary
/// range, spills into its own disjoint segment here. Segments sit
/// well above every historical range (tables 20k, virtual catalogs
/// 100k/200k, sequences 300k, constraints/backing/secondary/views/
/// attrdef/functions 400k-1M) and far below the unsigned 32-bit
/// PostgreSQL oid limit; they never overlap each other. Total
/// capacity per class is the primary range plus 2,000,000 slots.
pub(crate) const OID_OVERFLOW_TABLES: (i64, i64) = (10_000_000, 12_000_000);
pub(crate) const OID_OVERFLOW_CONSTRAINTS: (i64, i64) = (12_000_000, 14_000_000);
pub(crate) const OID_OVERFLOW_BACKING_INDEXES: (i64, i64) = (14_000_000, 16_000_000);
pub(crate) const OID_OVERFLOW_SECONDARY_INDEXES: (i64, i64) = (16_000_000, 18_000_000);
pub(crate) const OID_OVERFLOW_VIEWS: (i64, i64) = (18_000_000, 20_000_000);
pub(crate) const OID_OVERFLOW_ATTRDEF: (i64, i64) = (20_000_000, 22_000_000);
pub(crate) const OID_OVERFLOW_FUNCTIONS: (i64, i64) = (22_000_000, 24_000_000);

/// Base of the positional `pg_auth_members.oid` counter. Membership
/// rows are not persisted (they are renumbered from this base on
/// every catalog build), so the counter may move freely; it starts
/// at 24_000_000, just above the function overflow segment
/// `[22M, 24M)`, disjoint from every other OID class including the
/// synthetic type input/output fallback at 1_000_000+. It previously
/// started at 900_000, inside the function class `[900k, 1M)`, so a
/// membership row and a user function could share an OID.
pub(crate) const AUTH_MEMBERS_OID_BASE: i64 = 24_000_000;

/// Deterministic collision-free OID assignment for one object class.
///
/// `items` pairs each object's identity key with its historical
/// primary candidate OID. Assignment is a pure function of the
/// object set (independent of creation/enumeration order), so the
/// same schema yields the same OIDs on every engine, after
/// restart, backup/restore and leader change:
///
/// 1. Objects whose primary candidate is unique in the set keep
///    it, unconditionally (their slots are reserved first, so a
///    probing chain from a colliding group can never steal a
///    non-colliding object's historical OID).
/// 2. The remaining colliding objects are processed in sorted key
///    order: the first member of each candidate group keeps the
///    candidate, later members linear-probe (+1, wrapping inside
///    `[lo, hi)`, skipping reserved slots) to the next free slot;
///    a full primary range spills into `[ov_lo, ov_hi)` in
///    increasing order.
///
/// Duplicate keys keep the first assignment in sorted order. If
/// both ranges are exhausted the primary candidate is returned as
/// a last resort (a duplicate, never a hang); capacities above
/// make that unreachable in practice.
pub(crate) fn assign_class_oids<K: Ord + Eq + std::hash::Hash>(
    mut items: Vec<(K, i64)>,
    lo: i64,
    hi: i64,
    ov_lo: i64,
    ov_hi: i64,
) -> std::collections::HashMap<K, i64> {
    items.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    items.dedup_by(|a, b| a.0 == b.0);
    let mut used: std::collections::HashSet<i64> =
        std::collections::HashSet::with_capacity(items.len());
    let mut out: std::collections::HashMap<K, i64> =
        std::collections::HashMap::with_capacity(items.len());
    // Pass 1: reserve the primary candidate of every object whose
    // candidate is unique in the set.
    let mut primary_counts: std::collections::HashMap<i64, usize> =
        std::collections::HashMap::with_capacity(items.len());
    for (_, primary) in &items {
        *primary_counts
            .entry((*primary).clamp(lo, hi - 1))
            .or_insert(0) += 1;
    }
    let mut colliding: Vec<(K, i64)> = Vec::new();
    for (key, primary) in items {
        let start = primary.clamp(lo, hi - 1);
        if primary_counts[&start] == 1 {
            used.insert(start);
            out.insert(key, start);
        } else {
            colliding.push((key, start));
        }
    }
    // Pass 2: colliding groups in sorted key order (items were
    // sorted above, and `colliding` preserves that order). The
    // first member of a group takes the candidate; later members
    // probe forward to a slot that is neither used nor reserved.
    let mut ov_hint = ov_lo;
    for (key, start) in colliding {
        let mut cand = start;
        while used.contains(&cand) {
            cand += 1;
            if cand >= hi {
                cand = lo;
            }
            if cand == start {
                break;
            }
        }
        if used.contains(&cand) {
            // Primary range exhausted: scan the overflow segment
            // from a monotone hint (used slots only grow).
            let ov_start = ov_hint;
            let mut ocand = ov_hint;
            loop {
                if !used.contains(&ocand) {
                    break;
                }
                ocand += 1;
                if ocand >= ov_hi {
                    ocand = ov_lo;
                }
                if ocand == ov_start {
                    break;
                }
            }
            if used.contains(&ocand) {
                cand = start;
            } else {
                cand = ocand;
                ov_hint = ocand + 1;
                if ov_hint >= ov_hi {
                    ov_hint = ov_lo;
                }
            }
        }
        used.insert(cand);
        out.insert(key, cand);
    }
    out
}

/// Assign collision-free user-table oids for `names` (any order; the
/// assignment is deterministic in sorted-name order).
pub(super) fn assign_user_oids(names: &[String]) -> std::collections::HashMap<String, i64> {
    // Key by the lowercased lookup name: quoted mixed-case tables keep
    // their spelling for display, but catalog lookups are case-insensitive.
    let items: Vec<(String, i64)> = names
        .iter()
        .map(|n| {
            let key = n.to_ascii_lowercase();
            let primary = fnv1a_oid(&key);
            (key, primary)
        })
        .collect();
    assign_class_oids(
        items,
        USER_OID_BASE,
        USER_OID_BASE + USER_OID_RANGE,
        OID_OVERFLOW_TABLES.0,
        OID_OVERFLOW_TABLES.1,
    )
}

/// Stable OID for a user table (see [`assign_user_oids`]). `0` when the
/// table is unknown.
pub fn table_oid(engine: &crate::Engine, name: &str) -> i64 {
    let key = name
        .rsplit('.')
        .next()
        .unwrap_or(name)
        .trim_matches('"')
        .to_ascii_lowercase();
    let names = user_table_names(engine);
    if let Some(oid) = assign_user_oids(&names).get(&key) {
        return *oid;
    }
    virtual_oid(&key)
}

/// Whether a client type OID is a PostgreSQL array type (the common
/// element types; used for parameter folding in TVF arguments such as
/// a whole-array `unnest($1)` parameter).
/// PostgreSQL array type OID for a scalar element OID (`int4` 23 ->
/// `_int4` 1007), for inferring `col = ANY($1)` parameter types
/// (#605). `None` for element types with no built-in array type we
/// model, so the slot stays unknown instead of being guessed.
pub(super) fn array_oid_of_elem(oid: u32) -> Option<u32> {
    Some(match oid {
        16 => 1000,   // bool
        17 => 1001,   // bytea
        18 => 1002,   // char
        19 => 1003,   // name
        21 => 1005,   // int2
        20 => 1016,   // int8
        23 => 1007,   // int4
        25 => 1009,   // text
        26 => 1028,   // oid
        700 => 1021,  // float4
        701 => 1022,  // float8
        1042 => 1014, // bpchar
        1043 => 1015, // varchar
        1082 => 1182, // date
        1083 => 1183, // time
        1114 => 1115, // timestamp
        114 => 199,   // json
        1184 => 1185, // timestamptz
        1186 => 1187, // interval
        1700 => 1231, // numeric
        2950 => 2951, // uuid
        3802 => 3807, // jsonb
        _ => return None,
    })
}

/// Scalar element OID of a PostgreSQL array type OID (inverse of
/// [`array_oid_of_elem`] for the types we model).
pub(super) fn elem_oid_of_array(oid: u32) -> Option<u32> {
    Some(match oid {
        1000 => 16,
        1001 => 17,
        1002 => 18,
        1003 => 19,
        1005 => 21,
        1016 => 20,
        1007 => 23,
        1009 => 25,
        1014 => 1042,
        1015 => 1043,
        1021 => 700,
        1022 => 701,
        1028 => 26,
        1182 => 1082,
        1183 => 1083,
        1115 => 1114,
        1185 => 1184,
        1187 => 1186,
        1231 => 1700,
        2951 => 2950,
        _ => return None,
    })
}

pub(crate) fn is_array_oid(oid: u32) -> bool {
    matches!(
        oid,
        1000..=1022
            | 1027
            | 1028
            | 1033
            | 1034
            | 1040
            | 1041
            | 1115
            | 1182
            | 1183
            | 1185
            | 1187
            | 1270
            | 1231
            | 199
            | 2951
            | 3807
            | 3210
    )
}

/// PG parameter OID for a user column, honouring the typmod-encoded
/// temporal kinds (DATE / TIME / TIMESTAMPTZ are all physically TIMESTAMP).
pub(super) fn column_param_oid(col: &crate::ColumnDef) -> u32 {
    if col.ty == ColumnType::Symbol
        && col.declared_symbol_type() == crate::types::DeclaredSymbolType::Legacy
    {
        return 25;
    }
    col.pg_type_typmod().0
}

/// PG parameter OID for an explicit cast target (`$1::timestamptz`,
/// `$1::int4`, `$1::jsonb`, `$1::text[]`, ...). Mirrors PostgreSQL's
/// parse-time parameter typing.
pub(super) fn data_type_param_oid(dt: &sast::DataType) -> Option<u32> {
    // Text-family spellings all collapse to SqlType::Text internally;
    // distinguish them from the declared type token.
    let printed = dt.to_string().to_ascii_uppercase();
    let head = match printed.find('(') {
        Some(i) => printed[..i].trim(),
        None => printed.trim(),
    };
    let head = head.rsplit('.').next().unwrap_or(head).trim();
    match head {
        "TEXT" | "STRING" => return Some(25),
        "VARCHAR" | "CHARACTER VARYING" | "CHAR VARYING" | "NVARCHAR" => return Some(1043),
        "CHAR" | "CHARACTER" | "BPCHAR" => return Some(1042),
        "NAME" => return Some(19),
        "INT2VECTOR" => return Some(22),
        "OIDVECTOR" => return Some(30),
        // OID-alias types have their own PostgreSQL OIDs; collapsing them
        // to the internal Long storage type would report int8 (20) and
        // make drivers send integer-looking parameters that PostgreSQL
        // resolves from names (`CAST($1 AS regclass)` with
        // 'pg_catalog.pg_class', SQLAlchemy dialect reflection).
        "OID" => return Some(26),
        // `oid[]`: the generic path below maps the element through its
        // Long storage type and would report int8[] (1016); PostgreSQL
        // reports _oid (1028) — the OID asyncpg's codec registry keys
        // its built-in oid[] codec on, so reporting 1016 for the
        // introspection bind made asyncpg loop on missing codecs (#665).
        "OID[]" => return Some(1028),
        "REGCLASS" => return Some(2205),
        "REGPROC" => return Some(24),
        "REGTYPE" => return Some(2206),
        "REGPROCEDURE" => return Some(2202),
        "REGOPERATOR" => return Some(2203),
        "REGOPER" => return Some(2204),
        "REGNAMESPACE" => return Some(4089),
        "REGROLE" => return Some(4096),
        "REGCONFIG" => return Some(3734),
        "REGDICTIONARY" => return Some(3769),
        "REGCOLLATION" => return Some(4191),
        _ => {}
    }
    let ty = crate::sql::plan::sql_type_from_data_type(dt).ok()?;
    Some(match ty {
        crate::SqlType::Bool => 16,
        crate::SqlType::Short => 21,
        crate::SqlType::Int => 23,
        crate::SqlType::Long => 20,
        crate::SqlType::Real => 700,
        crate::SqlType::Float => 701,
        crate::SqlType::Text | crate::SqlType::Symbol => 25,
        crate::SqlType::Timestamp => 1114,
        crate::SqlType::Date => 1082,
        crate::SqlType::Time => 1083,
        crate::SqlType::TimestampTz => 1184,
        crate::SqlType::Interval => 1186,
        crate::SqlType::Json => 114,
        crate::SqlType::Jsonb => 3802,
        crate::SqlType::Array(oid) => oid,
        crate::SqlType::Numeric(_) => 1700,
        crate::SqlType::Uuid => 2950,
        crate::SqlType::TypedText(oid, _) => oid,
        crate::SqlType::Null => return None,
    })
}

/// Name unaliased `<qual>.tableoid` projections `tableoid` so the
/// output column keeps the PostgreSQL system-column name after the
/// expression rewrite replaces the reference with a bare OID literal.
pub(super) fn name_tableoid_projections_stmt(stmt: &mut sast::Statement) {
    match stmt {
        sast::Statement::Query(q) => name_tableoid_query(q),
        sast::Statement::Insert(ins) => {
            if let Some(src) = ins.source.as_mut() {
                name_tableoid_query(src);
            }
            if let Some(ret) = ins.returning.as_mut() {
                name_tableoid_items(ret);
            }
        }
        sast::Statement::Update(upd) => {
            if let Some(ret) = upd.returning.as_mut() {
                name_tableoid_items(ret);
            }
        }
        sast::Statement::Delete(del) => {
            if let Some(ret) = del.returning.as_mut() {
                name_tableoid_items(ret);
            }
        }
        _ => {}
    }
}

fn name_tableoid_query(q: &mut sast::Query) {
    if let Some(with) = q.with.as_mut() {
        for cte in with.cte_tables.iter_mut() {
            name_tableoid_query(&mut cte.query);
        }
    }
    name_tableoid_setexpr(&mut q.body);
}

fn name_tableoid_setexpr(body: &mut sast::SetExpr) {
    match body {
        sast::SetExpr::Select(sel) => name_tableoid_items(&mut sel.projection),
        sast::SetExpr::Query(q) => name_tableoid_query(q),
        sast::SetExpr::SetOperation { left, right, .. } => {
            name_tableoid_setexpr(left);
            name_tableoid_setexpr(right);
        }
        _ => {}
    }
}

fn is_tableoid_ref(e: &sast::Expr) -> bool {
    match e {
        sast::Expr::CompoundIdentifier(parts) => {
            parts.len() >= 2
                && parts
                    .last()
                    .is_some_and(|p| p.value.eq_ignore_ascii_case("tableoid"))
        }
        // pg_dump's pg_type query selects a bare `tableoid` (no alias).
        sast::Expr::Identifier(id) => id.value.eq_ignore_ascii_case("tableoid"),
        _ => false,
    }
}

fn name_tableoid_items(items: &mut [sast::SelectItem]) {
    for item in items.iter_mut() {
        if let sast::SelectItem::UnnamedExpr(e) = item {
            if is_tableoid_ref(e) {
                let expr = e.clone();
                *item = sast::SelectItem::ExprWithAlias {
                    expr,
                    alias: sast::Ident::new("tableoid".to_string()),
                };
            }
        }
    }
}

/// Whether the statement contains a bare `tableoid` identifier anywhere
/// (the only shape `rewrite_expr`'s bare-tableoid fold can fire on).
pub(super) fn stmt_has_bare_tableoid(stmt: &sast::Statement) -> bool {
    let mut found = false;
    let _ = walk_statement(stmt, &mut |e: &sast::Expr| {
        if let sast::Expr::Identifier(id) = e {
            if id.value.eq_ignore_ascii_case("tableoid") {
                found = true;
            }
        }
        Ok(())
    });
    found
}

/// Whether a relation OID is visible for an unqualified lookup
/// (`pg_table_is_visible`): information_schema relations are not in
/// the default search_path.
pub(crate) fn relation_oid_is_visible(oid: i64) -> bool {
    let lo = 100_000i64;
    let hi = lo + VIRTUAL_NAMES.len() as i64;
    if (lo..hi).contains(&oid) {
        let idx = (oid - lo) as usize;
        if let Some(name) = VIRTUAL_NAMES.get(idx) {
            return !is_information_schema_relation(name);
        }
    }
    true
}

pub(super) fn pg_type_io_oids(type_oid: i64) -> (i64, i64) {
    const ARRAY_OIDS: &[i64] = &[
        199, 1000, 1001, 1002, 1003, 1005, 1006, 1007, 1009, 1013, 1014, 1015, 1016, 1021, 1022,
        1028, 1041, 1115, 1182, 1183, 1185, 1187, 1231, 1270, 2210, 2951, 3807,
    ];
    if ARRAY_OIDS.contains(&type_oid) {
        return (750, 751); // array_in / array_out
    }
    PG_TYPE_IO
        .iter()
        .find(|(oid, _, _)| *oid == type_oid)
        .map(|(_, tin, tout)| (*tin, *tout))
        .unwrap_or((1_000_000 + type_oid * 2, 1_000_001 + type_oid * 2))
}

/// Resolve a builtin input/output function name to its real PostgreSQL
/// OID for `'name'::regproc` literals.
pub(super) fn pg_regproc_oid(name: &str) -> Option<i64> {
    let n = name.trim().trim_matches('"').to_ascii_lowercase();
    let tail = n.rsplit('.').next().unwrap_or(&n);
    Some(match tail {
        "array_in" => 750,
        "array_out" => 751,
        "boolin" => 1242,
        "boolout" => 1243,
        "byteain" => 1244,
        "byteaout" => 31,
        "charin" => 1245,
        "charout" => 33,
        "namein" => 34,
        "nameout" => 35,
        "int2in" => 38,
        "int2out" => 39,
        "int2vectorin" => 40,
        "int2vectorout" => 41,
        "int4in" => 42,
        "int4out" => 43,
        "textin" => 46,
        "textout" => 47,
        "oidvectorin" => 54,
        "oidvectorout" => 55,
        "float4in" => 200,
        "float4out" => 201,
        "float8in" => 214,
        "float8out" => 215,
        "json_in" => 321,
        "json_out" => 322,
        "int8in" => 460,
        "int8out" => 461,
        "inet_in" => 910,
        "inet_out" => 911,
        "bpcharin" => 1044,
        "bpcharout" => 1045,
        "varcharin" => 1046,
        "varcharout" => 1047,
        "date_in" => 1084,
        "date_out" => 1085,
        "time_in" => 1143,
        "time_out" => 1144,
        "timestamptz_in" => 1150,
        "timestamptz_out" => 1151,
        "interval_in" => 1160,
        "interval_out" => 1161,
        "timetz_in" => 1350,
        "timetz_out" => 1351,
        "numeric_in" => 1701,
        "numeric_out" => 1702,
        "oidin" => 1798,
        "oidout" => 1799,
        "uuid_in" => 2952,
        "uuid_out" => 2953,
        "unknownin" => 109,
        "unknownout" => 110,
        "jsonb_in" => 3806,
        "jsonb_out" => 3804,
        _ => return None,
    })
}

pub(super) fn pg_type_oid(col: &crate::ColumnDef) -> i64 {
    let (oid, _) = col.pg_type_typmod();
    i64::from(oid)
}

/// Primary oid candidate for a user view (`relkind='v'`): published
/// OIDs come from `assign_class_oids` over this candidate (see
/// `build_virtual_defs`). Range disjoint from user tables
/// (20k–100k), virtual catalogs (100k/200k), sequences (300k) and
/// backing indexes (500k).
pub(super) fn view_oid(name: &str) -> i64 {
    let mut h: u64 = 1469598103934665603;
    for b in name.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(1099511628211);
    }
    700_000 + (h % 100_000) as i64
}

/// PostgreSQL's built-in relation OIDs for the catalogs we model. pg_dump
/// keys its dumpable-object hash by these constants (`NamespaceRelationId`,
/// `RelationRelationId`, ...), so `tableoid` results for catalog queries must
/// use them rather than the engine's internal 100000+ virtual OIDs.
pub(super) fn pg_relation_oid(name: &str) -> Option<i64> {
    let oid = match name {
        "pg_default_acl" => 826,
        "pg_tablespace" => 1213,
        "pg_shdepend" => 1214,
        "pg_type" => 1247,
        "pg_attribute" => 1249,
        "pg_proc" => 1255,
        "pg_class" => 1259,
        "pg_authid" => 1260,
        "pg_auth_members" => 1261,
        "pg_database" => 1262,
        "pg_foreign_server" => 1417,
        "pg_user_mapping" => 1418,
        "pg_sequence" => 2224,
        "pg_foreign_data_wrapper" => 2328,
        "pg_shdescription" => 2396,
        "pg_aggregate" => 2600,
        "pg_am" => 2601,
        "pg_amop" => 2602,
        "pg_amproc" => 2603,
        "pg_attrdef" => 2604,
        "pg_cast" => 2605,
        "pg_constraint" => 2606,
        "pg_conversion" => 2607,
        "pg_depend" => 2608,
        "pg_description" => 2609,
        "pg_index" => 2610,
        "pg_inherits" => 2611,
        "pg_language" => 2612,
        "pg_largeobject" => 2613,
        "pg_namespace" => 2615,
        "pg_opclass" => 2616,
        "pg_operator" => 2617,
        "pg_rewrite" => 2618,
        "pg_statistic" => 2619,
        "pg_trigger" => 2620,
        "pg_opfamily" => 2753,
        "pg_db_role_setting" => 2964,
        "pg_largeobject_metadata" => 2995,
        "pg_extension" => 3079,
        "pg_foreign_table" => 3118,
        "pg_policy" => 3256,
        "pg_partitioned_table" => 3350,
        "pg_statistic_ext" => 3381,
        "pg_init_privs" => 3394,
        "pg_statistic_ext_data" => 3429,
        "pg_collation" => 3456,
        "pg_event_trigger" => 3466,
        "pg_enum" => 3501,
        "pg_range" => 3541,
        "pg_transform" => 3576,
        "pg_shseclabel" => 3592,
        "pg_seclabel" => 3596,
        "pg_ts_dict" => 3600,
        "pg_ts_parser" => 3601,
        "pg_ts_config" => 3602,
        "pg_ts_config_map" => 3603,
        "pg_ts_template" => 3764,
        "pg_replication_origin" => 6000,
        "pg_subscription" => 6100,
        "pg_subscription_rel" => 6102,
        "pg_publication" => 6104,
        "pg_publication_rel" => 6106,
        "pg_publication_namespace" => 6237,
        "pg_parameter_acl" => 6243,
        "pg_roles" => 12000,
        "pg_shadow" => 12005,
        "pg_group" => 12010,
        "pg_user" => 12014,
        "pg_policies" => 12018,
        "pg_rules" => 12023,
        "pg_views" => 12028,
        "pg_tables" => 12033,
        "pg_matviews" => 12038,
        "pg_indexes" => 12043,
        "pg_sequences" => 12048,
        "pg_stats" => 12053,
        "pg_stats_ext" => 12058,
        "pg_stats_ext_exprs" => 12063,
        "pg_publication_tables" => 12068,
        "pg_locks" => 12073,
        "pg_cursors" => 12077,
        "pg_settings" => 12104,
        "pg_stat_activity" => 12226,
        _ => return None,
    };
    Some(oid)
}

pub(super) fn virtual_oid(name: &str) -> i64 {
    if let Some(pos) = VIRTUAL_NAMES.iter().position(|v| *v == name) {
        return 100_000 + pos as i64;
    }
    CATALOG_NAMES
        .iter()
        .position(|v| *v == name)
        .map_or(0, |p| 200_000 + p as i64)
}

/// Real PostgreSQL catalog OID for `tableoid` purposes. pg_dump
/// keys catalog objects by (tableoid, oid) and looks namespaces
/// up under PG_NAMESPACE's oid (2615); our synthetic 100000-range
/// virtual oids make every such lookup miss ("schema with OID
/// 2200 does not exist"). Values oracle-verified against PG 18.7.
pub(super) fn real_catalog_oid(name: &str) -> Option<i64> {
    Some(match name {
        "pg_default_acl" => 826,
        "pg_tablespace" => 1213,
        "pg_shdepend" => 1214,
        "pg_type" => 1247,
        "pg_attribute" => 1249,
        "pg_proc" => 1255,
        "pg_class" => 1259,
        "pg_authid" | "pg_roles" => 1260,
        "pg_database" => 1262,
        "pg_foreign_server" => 1417,
        "pg_user_mapping" => 1418,
        "pg_sequence" => 2224,
        "pg_foreign_data_wrapper" => 2328,
        "pg_aggregate" => 2600,
        "pg_am" => 2601,
        "pg_cast" => 2605,
        "pg_constraint" => 2606,
        "pg_conversion" => 2607,
        "pg_depend" => 2608,
        "pg_description" => 2609,
        "pg_index" => 2610,
        "pg_language" => 2612,
        "pg_namespace" => 2615,
        "pg_opclass" => 2616,
        "pg_operator" => 2617,
        "pg_rewrite" => 2618,
        "pg_statistic" => 2619,
        "pg_trigger" => 2620,
        "pg_db_role_setting" => 2964,
        "pg_largeobject_metadata" => 2995,
        "pg_extension" => 3079,
        "pg_foreign_table" => 3118,
        "pg_policy" => 3256,
        "pg_partitioned_table" => 3350,
        "pg_statistic_ext" => 3381,
        "pg_statistic_ext_data" => 3429,
        "pg_collation" => 3456,
        "pg_event_trigger" => 3466,
        "pg_enum" => 3501,
        "pg_seclabel" => 3596,
        "pg_ts_dict" => 3600,
        "pg_ts_parser" => 3601,
        "pg_ts_config" => 3602,
        "pg_ts_template" => 3764,
        "pg_replication_origin" => 6000,
        "pg_subscription" => 6100,
        "pg_publication" => 6104,
        _ => return None,
    })
}

/// Primary (pre-probing) synthetic OID candidate for a catalog
/// object: an FNV-1a hash of the object's identity parts, mapped
/// into `[base + 1, base + 90_000]`. Identity-based (not positional)
/// so the same constraint/index in any engine — and in any refresh
/// ordering — starts from the same candidate OID. This replaces the
/// old positional assignment (`400_000 + enumeration index`), whose
/// collisions across engines in one process made the global
/// definition registry in `catalog_meta` serve another engine's
/// definition for a `pg_get_constraintdef`/`pg_get_indexdef` call
/// (the flaky `catalog_reports_constraints_defaults_and_generated_columns`
/// test).
///
/// The candidate alone collides (birthday paradox in a 90,000-value
/// range), so published OIDs come from [`assign_class_oids`], which
/// keeps the candidate for non-colliding objects and probes in
/// sorted identity order when two objects share one. The primary
/// ranges stay disjoint by base and are widened to the next class
/// base: constraints [400k, 500k), constraint backing indexes
/// [500k, 600k), secondary indexes [600k, 700k); views use their
/// own hash into [700k, 800k) in `view_oid`.
pub(crate) fn synthetic_oid(base: i64, parts: &[String]) -> i64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for part in parts {
        for b in part.bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        h ^= 0xff;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    base + 1 + (h % 90_000) as i64
}

/// `pg_constraint.oid` for a constraint (400k range).
pub(super) fn constraint_oid_of(c: &super::super::catalog_meta::TableConstraint) -> i64 {
    synthetic_oid(400_000, &constraint_identity_parts(c))
}

/// Backing-index OID for a PRIMARY KEY / UNIQUE constraint (500k
/// range); 0 for every other kind, as before.
pub(super) fn constraint_index_oid_of(c: &super::super::catalog_meta::TableConstraint) -> i64 {
    use super::super::catalog_meta::ConstraintKind;
    if !matches!(c.kind, ConstraintKind::PrimaryKey | ConstraintKind::Unique) {
        return 0;
    }
    synthetic_oid(500_000, &constraint_identity_parts(c))
}

/// `pg_index.indexrelid` / `pg_class.oid` primary candidate for a
/// secondary (CREATE INDEX) index (600k range).
pub(super) fn secondary_index_oid_of(
    name: &str,
    table: &str,
    columns: &[String],
    unique: bool,
) -> i64 {
    synthetic_oid(
        600_000,
        &[
            name.to_string(),
            table.to_string(),
            columns.join(","),
            unique.to_string(),
        ],
    )
}

/// Assigned (collision-free) secondary-index OID map for every
/// registered index, including constraint-backed ones (which are
/// not published as secondary pg_class rows but must keep the same
/// assignment everywhere an OID is resolved).
pub(super) fn secondary_oid_map(
    indexes: &[std::sync::Arc<super::super::indexes::SecondaryIndex>],
) -> std::collections::HashMap<Vec<String>, i64> {
    assign_class_oids(
        indexes
            .iter()
            .map(|index| {
                (
                    secondary_index_parts_of(index),
                    secondary_index_oid_of(
                        &index.def.name,
                        &index.def.table,
                        &index.def.columns,
                        index.def.unique,
                    ),
                )
            })
            .collect(),
        600_000,
        700_000,
        OID_OVERFLOW_SECONDARY_INDEXES.0,
        OID_OVERFLOW_SECONDARY_INDEXES.1,
    )
}
