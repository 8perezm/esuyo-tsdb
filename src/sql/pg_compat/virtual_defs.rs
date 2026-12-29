use super::*;

pub(super) fn build_virtual_defs(engine: &crate::Engine, users: &[UserInfo]) -> Vec<VDef> {
    use super::super::catalog_meta::ConstraintKind;
    use super::super::roles;
    let mut defs: Vec<VDef> = Vec::new();
    // Constraints shared by pg_class / pg_index / pg_constraint so their
    // synthetic oids agree across every reflection join.
    let constraints = all_constraints(engine);
    let index_constraints: Vec<&super::super::catalog_meta::TableConstraint> = constraints
        .iter()
        .filter(|c| matches!(c.kind, ConstraintKind::PrimaryKey | ConstraintKind::Unique))
        .collect();
    // Collision-free OID assignment per class (see
    // `assign_class_oids`): identity-hashed primary candidates,
    // probed in sorted identity order, so the OID is the same in
    // every engine and refresh and no two published objects share
    // one. Computed once here and shared by pg_class / pg_index /
    // pg_constraint / pg_depend / pg_indexes and the definition
    // registry below so every reflection join agrees.
    let constraint_oids: std::collections::HashMap<Vec<String>, i64> = assign_class_oids(
        constraints
            .iter()
            .map(|c| (constraint_identity_parts(c), constraint_oid_of(c)))
            .collect(),
        400_000,
        500_000,
        OID_OVERFLOW_CONSTRAINTS.0,
        OID_OVERFLOW_CONSTRAINTS.1,
    );
    let constraint_oid_assigned = |c: &super::super::catalog_meta::TableConstraint| -> i64 {
        constraint_oids
            .get(&constraint_identity_parts(c))
            .copied()
            .unwrap_or_else(|| constraint_oid_of(c))
    };
    let backing_index_oids: std::collections::HashMap<Vec<String>, i64> = assign_class_oids(
        index_constraints
            .iter()
            .map(|c| (constraint_identity_parts(c), constraint_index_oid_of(c)))
            .collect(),
        500_000,
        600_000,
        OID_OVERFLOW_BACKING_INDEXES.0,
        OID_OVERFLOW_BACKING_INDEXES.1,
    );
    let index_oid_of = |c: &super::super::catalog_meta::TableConstraint| -> i64 {
        backing_index_oids
            .get(&constraint_identity_parts(c))
            .copied()
            .unwrap_or(0)
    };

    // Secondary indexes (CREATE INDEX): identity-hashed candidates
    // (600_000 primary range, see `synthetic_oid`), disjoint from
    // constraint-index oids (500_000+) and constraint oids
    // (400_000+), probed collision-free over the full set.
    let sec_indexes = engine.all_indexes();
    let secondary_oids = secondary_oid_map(&sec_indexes);
    let sec_oid_of = |index: &std::sync::Arc<super::super::indexes::SecondaryIndex>| -> i64 {
        secondary_oids
            .get(&secondary_index_parts_of(index))
            .copied()
            .unwrap_or_else(|| {
                secondary_index_oid_of(
                    &index.def.name,
                    &index.def.table,
                    &index.def.columns,
                    index.def.unique,
                )
            })
    };
    // User views: same treatment over the view-name set.
    let view_oids: std::collections::HashMap<String, i64> = assign_class_oids(
        engine
            .view_names()
            .into_iter()
            .map(|name| {
                let primary = view_oid(&name);
                (name, primary)
            })
            .collect(),
        700_000,
        800_000,
        OID_OVERFLOW_VIEWS.0,
        OID_OVERFLOW_VIEWS.1,
    );
    let view_oid_assigned = |name: &str| -> i64 {
        view_oids
            .get(name)
            .copied()
            .unwrap_or_else(|| view_oid(name))
    };
    // A declared UNIQUE constraint is enforced by a same-named
    // secondary unique index, but in the catalog views it is ONE
    // relation: the constraint backing index (500_000 range). The
    // secondary-index loops below skip constraint-backed indexes so
    // pg_class / pg_index / pg_indexes never publish the same index
    // twice under two oids.
    let constraint_backed_unique: std::collections::HashSet<(String, String)> = index_constraints
        .iter()
        .filter(|c| c.kind == ConstraintKind::Unique)
        .map(|c| (c.table.clone(), c.name.clone()))
        .collect();
    let is_constraint_backed =
        |index: &std::sync::Arc<super::super::indexes::SecondaryIndex>| -> bool {
            constraint_backed_unique.contains(&(index.def.table.clone(), index.def.name.clone()))
        };

    // --- pg_namespace ---
    defs.push((
        "pg_namespace".into(),
        vec![
            col("oid", ColumnType::Long),
            col("nspname", ColumnType::Symbol),
            col("nspowner", ColumnType::Long),
            col("nspacl", ColumnType::Symbol),
        ],
        vec![
            vec![lng(NS_PG_CATALOG), txt("pg_catalog"), lng(10), nul()],
            vec![lng(NS_PUBLIC), txt("public"), lng(10), nul()],
            vec![
                lng(NS_INFO_SCHEMA),
                txt("information_schema"),
                lng(10),
                nul(),
            ],
        ],
    ));

    // Tables whose columns are NOT NULL (primary keys + declared
    // NOT NULL): used by pg_attribute.attnotnull and
    // information_schema.columns.is_nullable.
    let mut pk_cols: HashSet<(String, String)> = constraints
        .iter()
        .filter(|c| matches!(c.kind, ConstraintKind::PrimaryKey))
        .flat_map(|c| {
            let table = c.table.clone();
            c.columns
                .iter()
                .map(move |col| (table.clone(), col.clone()))
        })
        .collect();
    {
        let cat = engine
            .catalog()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (name, handle) in cat.iter() {
            if is_virtual_name(name) {
                continue;
            }
            let state = handle.enforcement();
            let schema = handle.schema();
            for id in &state.not_null {
                if let Some(def) = schema.iter().find(|c| c.id == *id) {
                    pk_cols.insert((handle.name().to_string(), def.name.clone()));
                }
            }
            for def in schema {
                if matches!(def.default, Some(crate::types::ColumnDefault::NextVal(_))) {
                    pk_cols.insert((handle.name().to_string(), def.name.clone()));
                }
            }
        }
    }
    // Tables with a backing index (PK / UNIQUE): used by
    // pg_class.relhasindex (N15), which psql `\d+` relies on.
    let mut indexed_tables: HashSet<String> =
        index_constraints.iter().map(|c| c.table.clone()).collect();
    for index in &sec_indexes {
        indexed_tables.insert(index.def.table.clone());
    }
    // pg_class.relchecks: number of declared CHECK constraints per
    // table (NOT NULL contype 'n' rows are not counted by PG here).
    let mut check_counts: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
    for c in &constraints {
        if c.kind == ConstraintKind::Check {
            *check_counts.entry(c.table.clone()).or_insert(0) += 1;
        }
    }

    // All relations (users + virtuals) for pg_class / pg_attribute.
    #[derive(Clone)]
    struct RelInfo {
        name: String,
        oid: i64,
        namespace: i64,
        kind: &'static str,
        schema: Vec<ColumnDef>,
        rows: usize,
        populated: bool,
    }
    let mut rels: Vec<RelInfo> = users
        .iter()
        .map(|u| RelInfo {
            name: u.name.clone(),
            oid: u.oid,
            namespace: NS_PUBLIC,
            kind: if u.is_matview { "m" } else { "r" },
            schema: u.schema.clone(),
            rows: u.row_count,
            populated: u.populated,
        })
        .collect();
    // SERIAL columns are real sequences: they appear in pg_class with
    // relkind 'S' so psql `\ds` and JDBC getTables('SEQUENCE') see them.
    for q in super::super::catalog_meta::gather_sequences(engine) {
        rels.push(RelInfo {
            name: q.name.clone(),
            oid: super::super::catalog_meta::sequence_oid(q.id),
            namespace: NS_PUBLIC,
            kind: "S",
            schema: vec![
                col("last_value", ColumnType::Long),
                col("log_cnt", ColumnType::Int),
                col("is_called", ColumnType::Bool),
            ],
            rows: usize::from(q.last_value.is_some()),
            populated: true,
        });
    }
    // PRIMARY KEY / UNIQUE backing indexes (relkind 'i'). psql `\di`,
    // SQLAlchemy get_indexes and pgjdbc getIndexInfo join pg_class on
    // pg_index.indexrelid, which is exactly `index_oid_of(c)`.
    for c in &index_constraints {
        let schema = users
            .iter()
            .find(|u| u.name == c.table)
            .map_or_else(Vec::new, |u| u.schema.clone());
        rels.push(RelInfo {
            name: c.name.clone(),
            oid: index_oid_of(c),
            namespace: NS_PUBLIC,
            kind: "i",
            schema,
            rows: 0,
            populated: true,
        });
    }
    // Secondary indexes (CREATE INDEX, relkind 'i'): psql `\di`,
    // `\d <table>` and pg_get_indexdef resolve through
    // pg_index.indexrelid, which is exactly `sec_oid_of(index)`.
    for index in sec_indexes.iter() {
        if is_constraint_backed(index) {
            continue;
        }
        let schema = users
            .iter()
            .find(|u| u.name.eq_ignore_ascii_case(&index.def.table))
            .map_or_else(Vec::new, |u| u.schema.clone());
        rels.push(RelInfo {
            name: index.def.name.clone(),
            oid: sec_oid_of(index),
            namespace: NS_PUBLIC,
            kind: "i",
            schema,
            rows: 0,
            populated: true,
        });
    }
    // User views created by CREATE VIEW (relkind 'v'). They are queryable
    // already; now psql `\dv`, SQLAlchemy get_view_names and JDBC
    // getTables(..., 'VIEW') can see them too.
    for vname in engine.view_names() {
        // N6: reflect the view's output columns so `\d vw` and the
        // pg_attribute / information_schema.columns joins return them.
        let schema = view_output_columns(engine, &vname)
            .into_iter()
            .filter_map(|(name, ty)| {
                let ct = ty.to_column_type()?;
                let mut cd = ColumnDef::new(name, ct).ok()?;
                if let SqlType::Numeric(tm) = ty {
                    cd.typmod = tm;
                }
                Some(cd)
            })
            .collect();
        rels.push(RelInfo {
            name: vname.clone(),
            oid: view_oid_assigned(&vname),
            namespace: NS_PUBLIC,
            kind: "v",
            schema,
            rows: 0,
            populated: true,
        });
    }
    for vname in all_virtual_names() {
        if vname == "tables" || vname == "columns" || vname == "schemata" {
            continue; // bare aliases share the info-schema relations below
        }
        // PG-catalog virtuals live in pg_catalog; information-schema
        // compat views live in information_schema as views ('v').
        let info = is_information_schema_relation(vname);
        let ns = if info { NS_INFO_SCHEMA } else { NS_PG_CATALOG };
        rels.push(RelInfo {
            name: vname.to_string(),
            oid: virtual_oid(vname),
            namespace: ns,
            kind: if info { "v" } else { "r" },
            schema: virtual_schema(vname),
            rows: 0,
            populated: true,
        });
    }
    // info-schema relations themselves, in their schema
    for vname in ["tables", "columns", "schemata"] {
        rels.push(RelInfo {
            name: vname.to_string(),
            oid: virtual_oid(vname),
            namespace: NS_INFO_SCHEMA,
            kind: "v",
            schema: virtual_schema(vname),
            rows: 0,
            populated: true,
        });
    }

    // Role catalog for pg_class.relacl / relowner and
    // pg_attribute.attacl (psql \dp / \z read these).
    let role_catalog = engine.roles_snapshot();
    let bootstrap_user = engine.bootstrap_user();

    // --- pg_class ---
    defs.push((
        "pg_class".into(),
        vec![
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
        rels.iter()
            .map(|r| {
                let owner_name: &str = role_catalog
                    .owners
                    .get(&r.name)
                    .map(|o| o.as_str())
                    .unwrap_or(bootstrap_user.as_str());
                let relowner_oid = engine
                    .role_def(owner_name)
                    .map(|d| d.oid as i64)
                    .unwrap_or(10);
                // aclitem[] text for user tables/views: owner first
                // (implicit all privileges), then explicit grants;
                // PUBLIC displays as the empty grantee. Anything else
                // (virtuals, sequences, indexes) keeps NULL (= the
                // default ACL) as before.
                let relacl_value = if r.namespace == NS_PUBLIC && (r.kind == "r" || r.kind == "v") {
                    let mut items: Vec<String> = vec![format!(
                        "{owner_name}={}/{}",
                        roles::acl_privilege_letters(roles::PRIV_ALL, false),
                        owner_name
                    )];
                    for ((table, grantee), (bits, go)) in &role_catalog.table_grants {
                        if table == &r.name && *bits != 0 {
                            let g = if grantee == roles::PUBLIC_GRANTEE {
                                ""
                            } else {
                                grantee.as_str()
                            };
                            items.push(format!(
                                "{}={}/{}",
                                g,
                                roles::acl_privilege_letters(*bits, *go),
                                owner_name
                            ));
                        }
                    }
                    let elems: Vec<String> = items
                        .iter()
                        .map(|i| format!("\"{}\"", i.replace('\\', "\\\\").replace('"', "\\\"")))
                        .collect();
                    txt(&format!("{{{}}}", elems.join(",")))
                } else {
                    nul()
                };
                vec![
                    lng(r.oid),
                    txt(&r.name),
                    lng(r.namespace),
                    lng(0),
                    lng(0),
                    lng(relowner_oid),
                    // Access method: heap (2) for tables/views, btree
                    // (403) for indexes, as in PostgreSQL. pgjdbc's
                    // getIndexInfo joins pg_am on relam.
                    lng(if r.kind == "i" { 403 } else { 2 }),
                    lng(r.oid),
                    lng(0),
                    // relpages: an (empty) btree index occupies one
                    // page in PostgreSQL; tables/views report 0 here.
                    lng(if r.kind == "i" { 1 } else { 0 }),
                    flt(r.rows as f64),
                    lng(0),
                    lng(0),
                    lng(0),
                    boolean(indexed_tables.contains(&r.name)),
                    boolean(false),
                    txt("p"),
                    txt(r.kind),
                    lng(r.schema.len() as i64),
                    lng(check_counts.get(&r.name).copied().unwrap_or(0)),
                    boolean(false),
                    boolean(false),
                    boolean(false),
                    boolean(false),
                    boolean(false),
                    lng(0),
                    lng(0),
                    boolean(r.populated),
                    txt("d"),
                    boolean(false),
                    lng(0),
                    relacl_value,
                    nul(),
                ]
            })
            .collect(),
    ));

    // --- pg_attribute ---
    let mut attr_rows: Vec<Vec<Value>> = Vec::new();
    for rel in &rels {
        // System columns (F10, constraints4): PostgreSQL lists
        // ctid/xmin/cmin/xmax/cmax/tableoid (attnum -1..-6) on
        // every ordinary table, values verified against the PG
        // 18.7 oracle (atttypid: tid 27, xid 28, cid 29, oid 26;
        // all attnotnull). Clients normally filter attnum > 0.
        if rel.kind == "r" {
            const SYSTEM_COLS: [(&str, i64, i64, i64, bool, &str); 6] = [
                ("ctid", -1, 27, 6, false, "p"),
                ("xmin", -2, 28, 4, true, "i"),
                ("cmin", -3, 29, 4, true, "i"),
                ("xmax", -4, 28, 4, true, "i"),
                ("cmax", -5, 29, 4, true, "i"),
                ("tableoid", -6, 26, 4, true, "i"),
            ];
            for (name, attnum, typid, len, byval, align) in SYSTEM_COLS {
                attr_rows.push(vec![
                    lng(rel.oid),
                    txt(name),
                    lng(attnum),
                    boolean(true),
                    lng(typid),
                    lng(len),
                    txt("p"),
                    boolean(byval),
                    txt(align),
                    lng(0),
                    lng(0),
                    lng(-1),
                    nul(),
                    nul(),
                    nul(),
                    nul(),
                    lng(-1),
                    lng(0),
                    txt(""),
                    txt(""),
                    txt(""),
                    boolean(false),
                    boolean(true),
                    lng(0),
                    boolean(false),
                ]);
            }
        }
        for (i, cdef) in rel.schema.iter().enumerate() {
            // attacl: explicit column grants only (NULL = default,
            // owner-implicit), as aclitem[] text for psql \dp.
            let attacl_value = {
                let mut items: Vec<String> = Vec::new();
                if rel.namespace == NS_PUBLIC && (rel.kind == "r" || rel.kind == "v") {
                    let owner_name: &str = role_catalog
                        .owners
                        .get(&rel.name)
                        .map(|o| o.as_str())
                        .unwrap_or(bootstrap_user.as_str());
                    for ((table, column, grantee), (bits, go)) in &role_catalog.column_grants {
                        if table == &rel.name && column == &cdef.name && *bits != 0 {
                            let g = if grantee == roles::PUBLIC_GRANTEE {
                                ""
                            } else {
                                grantee.as_str()
                            };
                            items.push(format!(
                                "{}={}/{}",
                                g,
                                roles::acl_privilege_letters(*bits, *go),
                                owner_name
                            ));
                        }
                    }
                }
                if items.is_empty() {
                    nul()
                } else {
                    let elems: Vec<String> = items
                        .iter()
                        .map(|i| format!("\"{}\"", i.replace('\\', "\\\\").replace('"', "\\\"")))
                        .collect();
                    txt(&format!("{{{}}}", elems.join(",")))
                }
            };
            let generated = expr_generated(engine, &rel.name, &cdef.name);
            let has_expr_default = expr_column_default(engine, &rel.name, &cdef.name).is_some();
            attr_rows.push(vec![
                lng(rel.oid),
                txt(&cdef.name),
                lng(i as i64 + 1),
                // Serial columns carry an implied NOT NULL (decision D9);
                // PRIMARY KEY columns are NOT NULL in PostgreSQL (N4).
                boolean(
                    matches!(cdef.default, Some(ColumnDefault::NextVal(_)))
                        || pk_cols.contains(&(rel.name.clone(), cdef.name.clone())),
                ),
                lng(pg_type_oid(cdef)),
                lng(typlen(cdef)),
                txt(if cdef.ty == ColumnType::Symbol {
                    "x"
                } else {
                    "p"
                }),
                boolean(cdef.ty != ColumnType::Symbol),
                txt("i"),
                lng(0),
                lng(0),
                lng(-1),
                attacl_value,
                nul(),
                nul(),
                // PostgreSQL reports attmissingval NULL for ordinary
                // defaults and generated columns (defaults are exposed
                // via pg_attrdef / information_schema.column_default).
                nul(),
                lng(i64::from(cdef.pg_type_typmod().1)),
                lng(0),
                txt(""),
                txt(if generated.is_some() { "s" } else { "" }),
                txt(""),
                boolean(false),
                boolean(true),
                lng(0),
                boolean(cdef.default.is_some() || has_expr_default || generated.is_some()),
            ]);
        }
    }
    defs.push((
        "pg_attribute".into(),
        vec![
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
        attr_rows,
    ));

    // --- pg_type ---
    let builtin_types: [(i64, &str, i64, &str); 16] = [
        (16, "bool", 1, "B"),
        (20, "int8", 8, "N"),
        (21, "int2", 2, "N"),
        (23, "int4", 4, "N"),
        (25, "text", -1, "S"),
        (700, "float4", 4, "N"),
        (701, "float8", 8, "N"),
        (1042, "bpchar", -1, "S"),
        (1043, "varchar", -1, "S"),
        (19, "name", 64, "S"),
        (26, "oid", 4, "N"),
        (2205, "regclass", 4, "N"),
        (1700, "numeric", -1, "N"),
        (2950, "uuid", 16, "U"),
        // OID 705 (unknown): bare `SELECT ?` and NULL-typed results
        // carry it on the wire; without a pg_type row pgjdbc's
        // TypeInfoCache.getSQLType NPEs. PG: typlen -2,
        // category 'X', pseudo-type.
        (705, "unknown", -2, "X"),
        (17, "bytea", -1, "U"),
    ];
    let typarray_of = |oid: i64| -> i64 {
        match oid {
            16 => 1000,
            21 => 1005,
            23 => 1007,
            20 => 1016,
            700 => 1021,
            701 => 1022,
            25 => 1009,
            1042 => 1014,
            1043 => 1015,
            19 => 1003,
            26 => 1028,
            2205 => 2210,
            1700 => 1231,
            2950 => 2951,
            17 => 1001,
            _ => 0,
        }
    };
    defs.push((
        "pg_type".into(),
        vec![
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
        builtin_types
            .iter()
            .map(|(oid, name, len, cat)| {
                // Real PostgreSQL input/output function OIDs
                // follow-up): clients compare `typinput` against builtin
                // regproc literals such as `'boolin'::regproc`.
                let (tin, tout) = pg_type_io_oids(*oid);
                vec![
                    lng(*oid),
                    txt(name),
                    lng(NS_PG_CATALOG),
                    lng(10),
                    lng(*len),
                    boolean(*len > 0),
                    // PG: `unknown` is a pseudo-type (typtype 'p').
                    txt(if *oid == 705 { "p" } else { "b" }),
                    txt(cat),
                    boolean(false),
                    boolean(true),
                    txt(","),
                    lng(0),
                    lng(0),
                    lng(typarray_of(*oid)),
                    lng(tin),
                    lng(tout),
                    lng(0),
                    lng(0),
                    lng(0),
                    lng(0),
                    lng(0),
                    txt("i"),
                    txt("p"),
                    boolean(false),
                    lng(0),
                    lng(-1),
                    lng(0),
                    lng(0),
                    nul(),
                    nul(),
                    nul(),
                ]
            })
            // Extra builtin types asyncpg discovers at connect time. Without
            // these rows `conn.fetchval` for char/int2vector/int2[]/oidvector/
            // oid[]/inet returns None and asyncpg has no codec, even though
            // the column OIDs the wire layer emits are real. `typelem` marks
            // the array/vector element OID; `typinput = -1` is the same
            // never-equal regproc sentinel used for `array_in` elsewhere, so
            // asyncpg's `typinput='pg_catalog.array_in'::regproc` array
            // detection recognises the array forms.
            .chain(
                [
                    // oid, name, typlen, byval, category, typelem, typarray, typinput, align
                    (18i64, "char", 1i64, true, "S", 0i64, 1002i64, 0i64, "c"),
                    (22, "int2vector", -2, false, "A", 21, 1006, 0, "i"),
                    (1005, "_int2", -1, false, "A", 21, 0, -1, "i"),
                    (30, "oidvector", -2, false, "A", 26, 1013, 0, "i"),
                    (1028, "_oid", -1, false, "A", 26, 0, -1, "i"),
                    (869, "inet", -1, false, "I", 0, 1041, 0, "i"),
                    // PG array aliases for name and "char" (asyncpg/SQLAlchemy
                    // resolve these by typname at connect time.
                    (1003, "_name", -1, false, "A", 19, 0, -1, "i"),
                    (1002, "_char", -1, false, "A", 18, 0, -1, "i"),
                    (1041, "_inet", -1, false, "A", 869, 0, -1, "i"),
                    (1006, "_int2vector", -1, false, "A", 22, 0, -1, "i"),
                    (1013, "_oidvector", -1, false, "A", 30, 0, -1, "i"),
                    (2210, "_regclass", -1, false, "A", 2205, 0, -1, "i"),
                    // Temporal scalars. `typelem`/`typarray`
                    // are the real PostgreSQL OIDs so clients that resolve
                    // type names / array element types from pg_type work.
                    // oid, name, typlen, byval, category, typelem, typarray, typinput, align
                    (1082, "date", 4, true, "D", 0, 1182, 0, "i"),
                    (1083, "time", 8, true, "D", 0, 1183, 0, "i"),
                    (1114, "timestamp", 8, true, "D", 0, 1115, 0, "i"),
                    (1184, "timestamptz", 8, true, "D", 0, 1185, 0, "i"),
                    (1186, "interval", 16, false, "T", 0, 1187, 0, "i"),
                    (1266, "timetz", 12, false, "D", 0, 1270, 0, "i"),
                    // Array types (category 'A', typelem = element oid).
                    (1182, "_date", -1, false, "A", 1082, 0, -1, "i"),
                    (1183, "_time", -1, false, "A", 1083, 0, -1, "i"),
                    (1115, "_timestamp", -1, false, "A", 1114, 0, -1, "i"),
                    (1185, "_timestamptz", -1, false, "A", 1184, 0, -1, "i"),
                    (1187, "_interval", -1, false, "A", 1186, 0, -1, "i"),
                    (1270, "_timetz", -1, false, "A", 1266, 0, -1, "i"),
                    (1009, "_text", -1, false, "A", 25, 0, -1, "i"),
                    (1000, "_bool", -1, false, "A", 16, 0, -1, "i"),
                    (1007, "_int4", -1, false, "A", 23, 0, -1, "i"),
                    (1016, "_int8", -1, false, "A", 20, 0, -1, "i"),
                    (1021, "_float4", -1, false, "A", 700, 0, -1, "i"),
                    (1022, "_float8", -1, false, "A", 701, 0, -1, "i"),
                    (1014, "_bpchar", -1, false, "A", 1042, 0, -1, "i"),
                    (1015, "_varchar", -1, false, "A", 1043, 0, -1, "i"),
                    (1231, "_numeric", -1, false, "A", 1700, 0, -1, "i"),
                    (2951, "_uuid", -1, false, "A", 2950, 0, -1, "i"),
                    (1001, "_bytea", -1, false, "A", 17, 0, -1, "i"),
                    // JSON types and their arrays.
                    (114, "json", -1, false, "U", 0, 199, 0, "i"),
                    (3802, "jsonb", -1, false, "U", 0, 3807, 0, "i"),
                    (199, "_json", -1, false, "A", 114, 0, -1, "i"),
                    (3807, "_jsonb", -1, false, "A", 3802, 0, -1, "i"),
                ]
                .into_iter()
                .map(|(oid, name, len, byval, cat, elem, array, _input, align)| {
                    // Arrays: real `array_in`/`array_out` OIDs (750/751),
                    // matching `'pg_catalog.array_in'::regproc` literals
                    //.
                    let (tin, tout) = pg_type_io_oids(oid);
                    vec![
                        lng(oid),
                        txt(name),
                        lng(NS_PG_CATALOG),
                        lng(10),
                        lng(len),
                        boolean(byval),
                        txt("b"),
                        txt(cat),
                        boolean(false),
                        boolean(true),
                        txt(","),
                        lng(0),
                        lng(elem),
                        lng(array),
                        lng(tin),
                        lng(tout),
                        lng(0),
                        lng(0),
                        lng(0),
                        lng(0),
                        lng(0),
                        txt(align),
                        txt("p"),
                        boolean(false),
                        lng(0),
                        lng(-1),
                        lng(0),
                        lng(0),
                        nul(),
                        nul(),
                        nul(),
                    ]
                }),
            )
            .collect(),
    ));

    // --- pg_database ---
    defs.push((
        "pg_database".into(),
        vec![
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
        vec![vec![
            lng(16384),
            txt("esuyo"),
            lng(10),
            lng(6),
            txt("c"),
            boolean(false),
            boolean(true),
            lng(-1),
            lng(1663),
            txt("C.UTF-8"),
            txt("C.UTF-8"),
            nul(),
            nul(),
            nul(),
            nul(),
        ]],
    ));

    // --- pg_roles / pg_user / pg_authid / pg_auth_members ---
    // Real rows from the role catalog (plus the virtual bootstrap
    // superuser when it has no catalog row). Password verifiers are
    // masked (NULL) unless the calling identity is superuser.
    {
        let role_defs = engine.all_role_defs();
        let ident = super::super::roles::current_identity();
        let show_passwords = ident.superuser;
        let valid_until = |d: &super::super::roles::RoleDef| match d.valid_until_ns {
            Some(ns) => Value::Timestamp(ns),
            None => nul(),
        };
        let mut pg_roles_rows: Vec<Vec<Value>> = Vec::new();
        let mut pg_user_rows: Vec<Vec<Value>> = Vec::new();
        let mut pg_authid_rows: Vec<Vec<Value>> = Vec::new();
        for d in &role_defs {
            let password = if show_passwords {
                d.pg_verifier().map(|v| txt(&v)).unwrap_or_else(nul)
            } else {
                nul()
            };
            // N6 parity: non-superusers see the PostgreSQL mask
            // (`********`) in pg_roles.rolpassword when a verifier
            // exists, not NULL. pg_user.usepassword stays NULL.
            let roles_password = if show_passwords {
                d.pg_verifier().map(|v| txt(&v)).unwrap_or_else(nul)
            } else if d.pg_verifier().is_some() {
                txt("********")
            } else {
                nul()
            };
            pg_roles_rows.push(vec![
                lng(d.oid as i64),
                txt(&d.name),
                boolean(d.superuser),
                boolean(d.inherit),
                boolean(d.createrole),
                boolean(d.createdb),
                boolean(d.login),
                boolean(false),
                lng(d.connlimit),
                roles_password,
                valid_until(d),
                boolean(false),
                nul(),
            ]);
            pg_user_rows.push(vec![
                lng(d.oid as i64),
                txt(&d.name),
                lng(d.oid as i64),
                boolean(d.createdb),
                boolean(d.superuser),
                boolean(false),
                nul(),
                boolean(false),
                nul(),
                valid_until(d),
                nul(),
            ]);
            pg_authid_rows.push(vec![
                lng(d.oid as i64),
                txt(&d.name),
                boolean(d.superuser),
                boolean(d.inherit),
                boolean(d.createrole),
                boolean(d.createdb),
                boolean(d.login),
                boolean(false),
                boolean(false),
                lng(d.connlimit),
                password,
                valid_until(d),
            ]);
        }
        defs.push((
            "pg_roles".into(),
            vec![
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
                col("rolconfig", ColumnType::Symbol),
            ],
            pg_roles_rows,
        ));
        defs.push((
            "pg_user".into(),
            vec![
                col("oid", ColumnType::Long),
                col("usename", ColumnType::Symbol),
                col("usesysid", ColumnType::Long),
                col("usecreatedb", ColumnType::Bool),
                col("usesuper", ColumnType::Bool),
                col("userepl", ColumnType::Bool),
                col("usepassword", ColumnType::Symbol),
                col("usebypassrls", ColumnType::Bool),
                col("passwd", ColumnType::Symbol),
                col("valuntil", ColumnType::Timestamp),
                col("useconfig", ColumnType::Symbol),
            ],
            pg_user_rows,
        ));
        defs.push((
            "pg_authid".into(),
            vec![
                col("oid", ColumnType::Long),
                col("rolname", ColumnType::Symbol),
                col("rolsuper", ColumnType::Bool),
                col("rolinherit", ColumnType::Bool),
                col("rolcreaterole", ColumnType::Bool),
                col("rolcreatedb", ColumnType::Bool),
                col("rolcanlogin", ColumnType::Bool),
                col("rolreplication", ColumnType::Bool),
                col("rolbypassrls", ColumnType::Bool),
                col("rolconnlimit", ColumnType::Long),
                col("rolpassword", ColumnType::Symbol),
                col("rolvaliduntil", ColumnType::Timestamp),
            ],
            pg_authid_rows,
        ));
        let catalog = engine.roles_snapshot();
        let oid_of = |name: &str| -> i64 {
            role_defs
                .iter()
                .find(|d| d.name == name)
                .map(|d| d.oid as i64)
                .unwrap_or(0)
        };
        let mut member_rows: Vec<Vec<Value>> = Vec::new();
        let mut next_oid: i64 = AUTH_MEMBERS_OID_BASE;
        for (member, granted) in &catalog.memberships {
            for (role, admin) in granted {
                member_rows.push(vec![
                    lng(next_oid),
                    lng(oid_of(role)),
                    lng(oid_of(member)),
                    lng(oid_of(&engine.bootstrap_user())),
                    boolean(*admin),
                    boolean(true),
                    boolean(true),
                ]);
                next_oid += 1;
            }
        }
        defs.push((
            "pg_auth_members".into(),
            vec![
                col("oid", ColumnType::Long),
                col("roleid", ColumnType::Long),
                col("member", ColumnType::Long),
                col("grantor", ColumnType::Long),
                col("admin_option", ColumnType::Bool),
                col("inherit_option", ColumnType::Bool),
                col("set_option", ColumnType::Bool),
            ],
            member_rows,
        ));
    }

    // --- pg_settings ---
    // No `is_superuser` row: PostgreSQL's pg_settings (pg_show_all_settings)
    // carries no such entry (verified against PG 18.7); the value is
    // only visible via current_setting/SHOW/ParameterStatus.
    let settings: [(&str, &str, &str); 14] = [
        ("server_version", "16.0 (esuyo-tsdb 0.1)", "string"),
        ("server_encoding", "UTF8", "string"),
        ("client_encoding", "UTF8", "string"),
        ("DateStyle", "ISO, MDY", "string"),
        ("TimeZone", "UTC", "string"),
        ("integer_datetimes", "on", "bool"),
        ("standard_conforming_strings", "on", "bool"),
        ("search_path", "\"$user\", public", "string"),
        ("application_name", "", "string"),
        ("IntervalStyle", "postgres", "string"),
        ("default_transaction_read_only", "off", "bool"),
        ("max_index_keys", "32", "int"),
        ("default_transaction_isolation", "read committed", "string"),
        ("transaction_isolation", "read committed", "string"),
    ];
    let mut setting_rows: Vec<Vec<Value>> = settings
        .iter()
        .map(|(n, v, t)| {
            // The `setting` column follows the session (#176):
            // a set_config/SET value wins over the boot default;
            // boot_val/reset_val below stay the static defaults.
            let current = super::super::expr::session_setting_value(n);
            vec![
                txt(n),
                txt(&current),
                nul(),
                txt("Client Connection Defaults"),
                txt(n),
                nul(),
                txt("user"),
                txt(t),
                txt("default"),
                nul(),
                nul(),
                nul(),
                txt(v),
                txt(v),
                nul(),
                nul(),
            ]
        })
        .collect();
    // #549: the bound listen port, context `postmaster` as in
    // PostgreSQL. Its setting follows the session value above
    // (wire login seeds the bound port; the recorded bound port
    // is the fallback), so boot/reset carry the same value, as
    // for the static rows.
    let port_value = super::super::expr::session_setting_value("port");
    setting_rows.push(vec![
        txt("port"),
        txt(&port_value),
        nul(),
        txt("Client Connection Defaults"),
        txt("port"),
        nul(),
        txt("postmaster"),
        txt("int"),
        txt("default"),
        nul(),
        nul(),
        nul(),
        txt(&port_value),
        txt(&port_value),
        nul(),
        nul(),
    ]);
    defs.push((
        "pg_settings".into(),
        vec![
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
        setting_rows,
    ));

    // --- empty stubs with the right columns ---
    defs.push((
        "pg_proc".into(),
        vec![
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
        // sql-udf hook: user-defined functions appear as pg_proc
        // rows (builtins stay unenumerated, as before) so psql
        // `\df` lists them.
        super::super::udf::pg_proc_rows(engine),
    ));
    defs.push((
        "pg_index".into(),
        vec![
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
        // One index per PRIMARY KEY / UNIQUE constraint. Clients
        // (SQLAlchemy get_indexes, pgjdbc getIndexInfo) read these
        // directly; no index is invented for ordinary columns.
        index_constraints
            .iter()
            .map(|c| {
                let relid = users
                    .iter()
                    .find(|u| u.name == c.table)
                    .map_or(0, |u| u.oid);
                let col_positions = users
                    .iter()
                    .find(|u| u.name == c.table)
                    .map(|u| {
                        c.columns
                            .iter()
                            .map(|name| {
                                u.schema
                                    .iter()
                                    .position(|d| d.name == *name)
                                    .map_or(0, |p| p as i64 + 1)
                            })
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                let indkey = col_positions
                    .iter()
                    .map(i64::to_string)
                    .collect::<Vec<_>>()
                    .join(" ");
                // Constraint indexes are ASC NULLS LAST per column.
                let indoption = vec!["0"; col_positions.len()].join(" ");
                // pg_get_indexdef has no engine handle; publish the
                // definition alongside the row it describes.
                super::super::catalog_meta::set_definition(
                    index_oid_of(c),
                    format!(
                        "CREATE UNIQUE INDEX {} ON public.{} USING btree ({})",
                        c.name,
                        c.table,
                        c.columns.join(", ")
                    ),
                );
                vec![
                    lng(index_oid_of(c)),
                    lng(relid),
                    lng(col_positions.len() as i64),
                    lng(col_positions.len() as i64),
                    boolean(true),
                    boolean(c.kind == super::super::catalog_meta::ConstraintKind::PrimaryKey),
                    boolean(false),
                    boolean(true),
                    boolean(false),
                    boolean(true),
                    boolean(false),
                    boolean(true),
                    boolean(true),
                    boolean(false),
                    txt(&indkey),
                    nul(),
                    nul(),
                    txt(&indoption),
                    nul(),
                    nul(),
                    lng(col_positions.len() as i64), // indnkeyatts
                    boolean(false),                  // indnullsnotdistinct
                ]
            })
            .collect(),
    ));
    // Secondary-index pg_index rows (appended to the def above):
    // indisunique from the definition; PRIMARY KEY bit always
    // false (a unique index is not a constraint — pg_constraint
    // gains no row). pg_get_indexdef resolves via the side-channel
    // definition registry keyed by the same synthetic oid.
    if let Some(def) = defs.iter_mut().find(|(n, _, _)| n == "pg_index") {
        for index in sec_indexes.iter() {
            if is_constraint_backed(index) {
                continue;
            }
            let table = &index.def.table;
            let owner = users.iter().find(|u| u.name.eq_ignore_ascii_case(table));
            let relid = owner.map_or(0, |u| u.oid);
            let col_positions: Vec<i64> = owner
                .map(|u| {
                    index
                        .def
                        .columns
                        .iter()
                        .map(|name| {
                            u.schema
                                .iter()
                                .position(|d| d.name.eq_ignore_ascii_case(name))
                                .map_or(0, |p| p as i64 + 1)
                        })
                        .collect()
                })
                .unwrap_or_default();
            let indkey = col_positions
                .iter()
                .map(i64::to_string)
                .collect::<Vec<_>>()
                .join(" ");
            super::super::catalog_meta::set_definition(
                sec_oid_of(index),
                index.def.definition_sql(),
            );
            def.2.push(vec![
                lng(sec_oid_of(index)),
                lng(relid),
                lng(col_positions.len() as i64),
                lng(col_positions.len() as i64),
                boolean(index.def.unique),
                boolean(false),
                boolean(false),
                boolean(true),
                boolean(false),
                boolean(true),
                boolean(false),
                boolean(true),
                boolean(true),
                boolean(false),
                txt(&indkey),
                nul(),
                nul(),
                txt(&index.def.indoption_sql()),
                nul(),
                nul(),
                lng(col_positions.len() as i64), // indnkeyatts
                boolean(false),                  // indnullsnotdistinct
            ]);
        }
    }
    defs.push((
        "pg_constraint".into(),
        vec![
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
        constraints
            .iter()
            .map(|c| {
                let relid = users
                    .iter()
                    .find(|u| u.name == c.table)
                    .map_or(0, |u| u.oid);
                let confrelid = c
                    .ref_table
                    .as_ref()
                    .and_then(|t| users.iter().find(|u| &u.name == t))
                    .map_or(0, |u| u.oid);
                // conkey/confkey are int2[] columns: PostgreSQL's text output
                // is a brace array literal (`{1,2}`), which pgjdbc splits on
                // commas. confkey is populated only for foreign keys.
                let conkey = users
                    .iter()
                    .find(|u| u.name == c.table)
                    .map(|u| {
                        c.columns
                            .iter()
                            .map(|name| {
                                u.schema
                                    .iter()
                                    .position(|d| d.name == *name)
                                    .map_or(0, |p| p as i64 + 1)
                            })
                            .collect::<Vec<i64>>()
                    })
                    .unwrap_or_default();
                let conkey = format!(
                    "{{{}}}",
                    conkey
                        .iter()
                        .map(i64::to_string)
                        .collect::<Vec<_>>()
                        .join(",")
                );
                let confkey: Option<String> = if c.kind == ConstraintKind::ForeignKey {
                    c.ref_table.as_ref().and_then(|t| {
                        users.iter().find(|u| &u.name == t).map(|u| {
                            let keys: Vec<i64> = c
                                .ref_columns
                                .iter()
                                .map(|name| {
                                    u.schema
                                        .iter()
                                        .position(|d| d.name == *name)
                                        .map_or(0, |p| p as i64 + 1)
                                })
                                .collect();
                            format!(
                                "{{{}}}",
                                keys.iter()
                                    .map(i64::to_string)
                                    .collect::<Vec<_>>()
                                    .join(",")
                            )
                        })
                    })
                } else {
                    None
                };
                // Same definition registry as pg_get_indexdef. CHECK
                // expressions come from the table's enforcement state.
                let check_def = if c.kind == ConstraintKind::Check {
                    let cat = engine
                        .catalog()
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    cat.iter()
                        .find(|(n, _)| **n == c.table)
                        .and_then(|(_, h)| {
                            h.enforcement()
                                .checks
                                .iter()
                                .find(|d| d.name == c.name)
                                .map(|d| d.expr_sql.clone())
                        })
                        .map(|sql| format!("CHECK (({sql}))"))
                } else {
                    None
                };
                let def = match c.kind {
                    ConstraintKind::PrimaryKey => {
                        format!("PRIMARY KEY ({})", c.columns.join(", "))
                    }
                    ConstraintKind::Unique => {
                        format!("UNIQUE ({})", c.columns.join(", "))
                    }
                    ConstraintKind::ForeignKey => format!(
                        "FOREIGN KEY ({}) REFERENCES {}({})",
                        c.columns.join(", "),
                        c.ref_table.as_deref().unwrap_or(""),
                        c.ref_columns.join(", ")
                    ),
                    ConstraintKind::Check => check_def.unwrap_or_default(),
                    ConstraintKind::NotNull => c
                        .columns
                        .first()
                        .map(|col| format!("NOT NULL {col}"))
                        .unwrap_or_default(),
                };
                if !def.is_empty() {
                    super::super::catalog_meta::set_definition(constraint_oid_assigned(c), def);
                }
                vec![
                    lng(constraint_oid_assigned(c)),
                    txt(&c.name),
                    lng(NS_PUBLIC),
                    txt(c.kind.pg_code()),
                    boolean(false),
                    boolean(false),
                    boolean(true),
                    lng(relid),
                    lng(0),
                    lng(index_oid_of(c)),
                    lng(0),
                    lng(confrelid),
                    txt("a"),
                    txt("a"),
                    txt("s"),
                    boolean(true),
                    lng(0),
                    boolean(!matches!(
                        c.kind,
                        ConstraintKind::Check | ConstraintKind::NotNull
                    )),
                    txt(&conkey),
                    match &confkey {
                        Some(k) => txt(k),
                        None => nul(),
                    },
                    nul(),
                    nul(),
                    nul(),
                    nul(),
                    nul(),
                    nul(),
                ]
            })
            .collect(),
    ));
    // Internal key-ordinal rows. `LATERAL unnest(ix.indkey) WITH
    // ORDINALITY` / `unnest(co.conkey)` from SQLAlchemy and pgjdbc is
    // rewritten (see sql/tvf.rs) into a plain join against this view.
    // Columns are ordered [attnum, ordinality, relid] so an alias of
    // `u(attnum, ordinality)` leaves `relid` available for the link
    // predicate added by the rewrite. Each key ordinal is published
    // under both its backing-index oid and its constraint oid.
    let mut key_rows: Vec<Vec<Value>> = Vec::new();
    for c in constraints.iter() {
        if c.columns.is_empty() {
            continue;
        }
        let col_positions = users
            .iter()
            .find(|u| u.name == c.table)
            .map(|u| {
                c.columns
                    .iter()
                    .map(|name| {
                        u.schema
                            .iter()
                            .position(|d| d.name == *name)
                            .map_or(0, |p| p as i64 + 1)
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let idx_oid = index_oid_of(c);
        for (ord, pos) in col_positions.into_iter().enumerate() {
            let ordinality = ord as i64 + 1;
            if idx_oid != 0 {
                key_rows.push(vec![lng(pos), lng(ordinality), lng(idx_oid)]);
            }
            key_rows.push(vec![
                lng(pos),
                lng(ordinality),
                lng(constraint_oid_assigned(c)),
            ]);
        }
    }
    // Secondary indexes (CREATE INDEX) have no pg_constraint row, but
    // pgjdbc's getIndexInfo expands pg_index.indkey for every index;
    // without rows here the _key_columns join drops secondary indexes
    //.
    for index in sec_indexes.iter() {
        if is_constraint_backed(index) {
            continue;
        }
        let owner = users
            .iter()
            .find(|u| u.name.eq_ignore_ascii_case(&index.def.table));
        let idx_oid = sec_oid_of(index);
        for (ord, name) in index.def.columns.iter().enumerate() {
            let pos = owner
                .map(|u| {
                    u.schema
                        .iter()
                        .position(|d| d.name.eq_ignore_ascii_case(name))
                        .map_or(0, |p| p as i64 + 1)
                })
                .unwrap_or(0);
            key_rows.push(vec![lng(pos), lng(ord as i64 + 1), lng(idx_oid)]);
        }
    }
    defs.push((
        "_key_columns".into(),
        vec![
            col("attnum", ColumnType::Long),
            col("ordinality", ColumnType::Long),
            col("relid", ColumnType::Long),
        ],
        key_rows,
    ));
    defs.push((
        "pg_sequence".into(),
        vec![
            col("seqrelid", ColumnType::Long),
            col("seqtypid", ColumnType::Long),
            col("seqstart", ColumnType::Long),
            col("seqincrement", ColumnType::Long),
            col("seqmax", ColumnType::Long),
            col("seqmin", ColumnType::Long),
            col("seqcache", ColumnType::Long),
            col("seqcycle", ColumnType::Bool),
        ],
        super::super::catalog_meta::gather_sequences(engine)
            .into_iter()
            .map(|q| {
                let (max, min, typid) = match q.ty {
                    ColumnType::Short => (32767, 1, 21),
                    ColumnType::Int => (2_147_483_647, 1, 23),
                    _ => (9_223_372_036_854_775_807, 1, 20),
                };
                vec![
                    lng(super::super::catalog_meta::sequence_oid(q.id)),
                    lng(typid),
                    lng(1),
                    lng(1),
                    lng(max),
                    lng(min),
                    lng(1),
                    boolean(false),
                ]
            })
            .collect(),
    ));
    defs.push((
        "pg_description".into(),
        vec![
            col("objoid", ColumnType::Long),
            col("classoid", ColumnType::Long),
            col("objsubid", ColumnType::Long),
            col("description", ColumnType::Symbol),
        ],
        Vec::new(),
    ));
    defs.push((
        "pg_attrdef".into(),
        vec![
            col("oid", ColumnType::Long),
            col("adrelid", ColumnType::Long),
            col("adnum", ColumnType::Long),
            col("adbin", ColumnType::Symbol),
        ],
        {
            // Identity-hashed candidates in their own [800k, 900k)
            // class range, probed collision-free: the previous
            // sequential counter from 700_000 collided with view
            // OIDs and shifted whenever a default was added to an
            // earlier table.
            let mut entries: Vec<(Vec<String>, i64, i64, String)> = Vec::new();
            for u in users {
                for (i, cdef) in u.schema.iter().enumerate() {
                    let expr = if let Some(sql) = expr_generated(engine, &u.name, &cdef.name) {
                        // pg_attrdef holds generated expressions too; PG
                        // displays them parenthesised.
                        Some(format!("({sql})"))
                    } else {
                        let mut expr = expr_column_default(engine, &u.name, &cdef.name);
                        if expr.is_none() {
                            if let Some(default) = cdef.default.as_ref() {
                                expr = Some(render_column_default(default));
                            }
                        }
                        expr
                    };
                    if let Some(sql) = expr {
                        entries.push((
                            vec![u.name.clone(), cdef.name.clone()],
                            u.oid,
                            i as i64 + 1,
                            sql,
                        ));
                    }
                }
            }
            let attrdef_oids: std::collections::HashMap<Vec<String>, i64> = assign_class_oids(
                entries
                    .iter()
                    .map(|(key, _, _, _)| (key.clone(), synthetic_oid(800_000, key)))
                    .collect(),
                800_000,
                900_000,
                OID_OVERFLOW_ATTRDEF.0,
                OID_OVERFLOW_ATTRDEF.1,
            );
            entries
                .into_iter()
                .map(|(key, relid, attnum, sql)| {
                    let oid = attrdef_oids
                        .get(&key)
                        .copied()
                        .unwrap_or_else(|| synthetic_oid(800_000, &key));
                    vec![lng(oid), lng(relid), lng(attnum), txt(&sql)]
                })
                .collect()
        },
    ));

    // --- pg_am / pg_tablespace ---
    defs.push((
        "pg_am".into(),
        vec![
            col("oid", ColumnType::Long),
            col("amname", ColumnType::Symbol),
            col("amhandler", ColumnType::Long),
            col("amtype", ColumnType::Symbol),
        ],
        vec![
            vec![lng(2), txt("heap"), lng(0), txt("t")],
            vec![lng(403), txt("btree"), lng(0), txt("f")],
        ],
    ));
    defs.push((
        "pg_tablespace".into(),
        vec![
            col("oid", ColumnType::Long),
            col("spcname", ColumnType::Symbol),
            col("spcowner", ColumnType::Long),
            col("spcacl", ColumnType::Symbol),
            col("spcoptions", ColumnType::Symbol),
        ],
        vec![
            vec![lng(1663), txt("pg_default"), lng(10), nul(), nul()],
            vec![lng(1664), txt("pg_global"), lng(10), nul(), nul()],
        ],
    ));

    // --- pg_tables view rows ---
    defs.push((
        "pg_tables".into(),
        vec![
            col("schemaname", ColumnType::Symbol),
            col("tablename", ColumnType::Symbol),
            col("tableowner", ColumnType::Symbol),
            col("tablespace", ColumnType::Symbol),
            col("hasindexes", ColumnType::Bool),
            col("hasrules", ColumnType::Bool),
            col("hastriggers", ColumnType::Bool),
            col("rowsecurity", ColumnType::Bool),
        ],
        users
            .iter()
            .filter(|u| !u.is_matview)
            .map(|u| {
                vec![
                    txt("public"),
                    txt(&u.name),
                    txt("esuyo"),
                    nul(),
                    boolean(false),
                    boolean(false),
                    boolean(false),
                    boolean(false),
                ]
            })
            .collect(),
    ));

    // --- pg_matviews rows ---
    defs.push((
        "pg_matviews".into(),
        vec![
            col("schemaname", ColumnType::Symbol),
            col("matviewname", ColumnType::Symbol),
            col("matviewowner", ColumnType::Symbol),
            col("tablespace", ColumnType::Symbol),
            col("hasindexes", ColumnType::Bool),
            col("ispopulated", ColumnType::Bool),
            col("definition", ColumnType::Symbol),
        ],
        engine
            .all_matview_defs()
            .iter()
            .map(|d| {
                vec![
                    txt("public"),
                    txt(&d.name),
                    txt("esuyo"),
                    nul(),
                    boolean(indexed_tables.contains(&d.name)),
                    boolean(d.populated),
                    txt(&d.query_sql),
                ]
            })
            .collect(),
    ));

    // --- information_schema.tables / columns / schemata ---
    // PostgreSQL privilege visibility: a
    // non-superuser sees a user table (and its columns) here only
    // when it owns the table or holds some privilege on it / its
    // columns. pg_class / pg_attribute stay world-readable, exactly
    // as in PostgreSQL. The bootstrap/superuser identity (the
    // default when no session snapshot is installed) sees
    // everything, preserving embedded behaviour.
    let ident = roles::current_identity();
    let info_visible = |table: &str, cols: &[String]| -> bool {
        if ident.superuser {
            return true;
        }
        const BITS: [u8; 6] = [
            roles::PRIV_SELECT,
            roles::PRIV_INSERT,
            roles::PRIV_UPDATE,
            roles::PRIV_DELETE,
            roles::PRIV_TRUNCATE,
            roles::PRIV_REFERENCES,
        ];
        BITS.iter()
            .any(|&b| crate::Engine::snapshot_has_table_priv(&ident, table, b, None))
            || cols.iter().any(|c| {
                BITS.iter().any(|&b| {
                    crate::Engine::snapshot_has_table_priv(
                        &ident,
                        table,
                        b,
                        Some(std::slice::from_ref(c)),
                    )
                })
            })
    };
    let tables_schema = vec![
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
    ];
    let table_rows: Vec<Vec<Value>> = users
        .iter()
        .filter(|u| {
            info_visible(
                &u.name,
                &u.schema.iter().map(|c| c.name.clone()).collect::<Vec<_>>(),
            )
        })
        .map(|u| {
            vec![
                txt("esuyo"),
                txt("public"),
                txt(&u.name),
                // esuyo extension: PostgreSQL omits matviews here;
                // we list them (not insertable) so tools see the
                // relation exists. See USER-GUIDE.
                txt(if u.is_matview {
                    "MATERIALIZED VIEW"
                } else {
                    "BASE TABLE"
                }),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                txt(if u.is_matview { "NO" } else { "YES" }),
                txt("NO"),
                nul(),
            ]
        })
        .chain(
            engine
                .view_names()
                .into_iter()
                .filter(|name| info_visible(name, &[]))
                .map(|name| {
                    // SQLAlchemy / JDBC getTables(..., 'VIEW') and Grafana read
                    // `information_schema.tables` as well as pg_class.relkind.
                    vec![
                        txt("esuyo"),
                        txt("public"),
                        txt(&name),
                        txt("VIEW"),
                        nul(),
                        nul(),
                        nul(),
                        nul(),
                        nul(),
                        txt("NO"),
                        txt("NO"),
                        nul(),
                    ]
                }),
        )
        .chain(
            all_virtual_names()
                .into_iter()
                .filter(|n| is_information_schema_relation(n))
                .map(|name| {
                    vec![
                        txt("esuyo"),
                        txt("information_schema"),
                        txt(name),
                        txt("VIEW"),
                        nul(),
                        nul(),
                        nul(),
                        nul(),
                        nul(),
                        txt("NO"),
                        txt("NO"),
                        nul(),
                    ]
                }),
        )
        .collect();
    defs.push(("tables".into(), tables_schema, table_rows.clone()));

    let columns_schema = vec![
        col("table_catalog", ColumnType::Symbol),
        col("table_schema", ColumnType::Symbol),
        col("table_name", ColumnType::Symbol),
        col("column_name", ColumnType::Symbol),
        col("ordinal_position", ColumnType::Long),
        col("column_default", ColumnType::Symbol),
        col("is_nullable", ColumnType::Symbol),
        col("data_type", ColumnType::Symbol),
        col("character_maximum_length", ColumnType::Long),
        col("character_octet_length", ColumnType::Long),
        col("numeric_precision", ColumnType::Long),
        col("numeric_precision_radix", ColumnType::Long),
        col("numeric_scale", ColumnType::Long),
        col("datetime_precision", ColumnType::Long),
        col("interval_type", ColumnType::Symbol),
        col("interval_precision", ColumnType::Long),
        col("character_set_catalog", ColumnType::Symbol),
        col("character_set_schema", ColumnType::Symbol),
        col("character_set_name", ColumnType::Symbol),
        col("collation_catalog", ColumnType::Symbol),
        col("collation_schema", ColumnType::Symbol),
        col("collation_name", ColumnType::Symbol),
        col("udt_catalog", ColumnType::Symbol),
        col("udt_schema", ColumnType::Symbol),
        col("udt_name", ColumnType::Symbol),
        col("is_updatable", ColumnType::Symbol),
        col("is_insertable", ColumnType::Symbol),
        col("is_generated", ColumnType::Symbol),
        col("generation_expression", ColumnType::Symbol),
        col("is_self_referencing", ColumnType::Symbol),
        col("is_identity", ColumnType::Symbol),
        col("identity_generation", ColumnType::Symbol),
        col("identity_start", ColumnType::Symbol),
        col("identity_increment", ColumnType::Symbol),
        col("identity_maximum", ColumnType::Symbol),
        col("identity_minimum", ColumnType::Symbol),
        col("identity_cycle", ColumnType::Symbol),
    ];
    let mut column_rows: Vec<Vec<Value>> = Vec::new();
    for u in users {
        for (i, cdef) in u.schema.iter().enumerate() {
            if !info_visible(&u.name, std::slice::from_ref(&cdef.name)) {
                continue;
            }
            let is_num = matches!(
                cdef.ty,
                ColumnType::Short
                    | ColumnType::Int
                    | ColumnType::Long
                    | ColumnType::Real
                    | ColumnType::Float
            );
            let generated = expr_generated(engine, &u.name, &cdef.name);
            column_rows.push(vec![
                txt("esuyo"),
                txt("public"),
                txt(&u.name),
                txt(&cdef.name),
                lng(i as i64 + 1),
                if generated.is_some() {
                    nul()
                } else {
                    match &cdef.default {
                        Some(dflt) => txt(&render_column_default(dflt)),
                        None => match expr_column_default(engine, &u.name, &cdef.name) {
                            Some(sql) => txt(&sql),
                            None => nul(),
                        },
                    }
                },
                // Serial columns are NOT NULL (decision D9); primary key
                // columns are NOT NULL in PostgreSQL (N4).
                txt(
                    if matches!(cdef.default, Some(ColumnDefault::NextVal(_)))
                        || pk_cols.contains(&(u.name.clone(), cdef.name.clone()))
                    {
                        "NO"
                    } else {
                        "YES"
                    },
                ),
                txt(&pg_data_type(cdef)),
                nul(),
                nul(),
                // PG information_schema precision (bits for int/float
                // families; PG fixture `_pg_numeric_precision`):
                // int2 16, int4 32, int8 64, float4 24, float8 53.
                match cdef.ty {
                    ColumnType::Short => lng(16),
                    ColumnType::Int => lng(32),
                    ColumnType::Long => lng(64),
                    ColumnType::Real => lng(24),
                    ColumnType::Float => lng(53),
                    // PG16 `_pg_numeric_precision(1700, tm)`: typmod decode,
                    // NULL for unconstrained numeric.
                    ColumnType::Numeric => match numeric_precision_scale(cdef) {
                        Some((p, _)) => lng(p),
                        None => nul(),
                    },
                    _ => nul(),
                },
                // PG16 `_pg_numeric_precision_radix`: 2 for int/float, 10
                // for numeric (constrained or not).
                if is_num {
                    lng(2)
                } else if cdef.ty == ColumnType::Numeric {
                    lng(10)
                } else {
                    nul()
                },
                // PG numeric_scale: 0 for integer types, NULL for floats,
                // typmod decode for numeric (PG16 `_pg_numeric_scale`).
                if matches!(
                    cdef.ty,
                    ColumnType::Short | ColumnType::Int | ColumnType::Long
                ) {
                    lng(0)
                } else if cdef.ty == ColumnType::Numeric {
                    match numeric_precision_scale(cdef) {
                        Some((_, s)) => lng(s),
                        None => nul(),
                    }
                } else {
                    nul()
                },
                if cdef.ty == ColumnType::Timestamp {
                    lng(6)
                } else {
                    nul()
                },
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                txt("pg_catalog"),
                txt("pg_catalog"),
                txt(&pg_type_name(cdef)),
                txt("YES"),
                txt("YES"),
                txt(if generated.is_some() {
                    "ALWAYS"
                } else {
                    "NEVER"
                }),
                match &generated {
                    Some(sql) => txt(&format!("({sql})")),
                    None => nul(),
                },
                txt("NO"),
                txt("NO"),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
            ]);
        }
    }
    // N6: user views expose their output columns through
    // information_schema.columns, mirroring pg_attribute above.
    for vname in engine.view_names() {
        for (i, (cname, sql_ty)) in view_output_columns(engine, &vname).into_iter().enumerate() {
            let ct = match sql_ty.to_column_type() {
                Some(ct) => ct,
                None => continue,
            };
            let mut cd = match ColumnDef::new(cname.clone(), ct) {
                Ok(cd) => cd,
                Err(_) => continue,
            };
            if let SqlType::Numeric(tm) = sql_ty {
                cd.typmod = tm;
            }
            let is_num = matches!(
                ct,
                ColumnType::Short
                    | ColumnType::Int
                    | ColumnType::Long
                    | ColumnType::Real
                    | ColumnType::Float
            );
            column_rows.push(vec![
                txt("esuyo"),
                txt("public"),
                txt(&vname),
                txt(&cname),
                lng(i as i64 + 1),
                nul(),
                txt("YES"),
                txt(&pg_data_type(&cd)),
                nul(),
                nul(),
                match ct {
                    ColumnType::Short => lng(16),
                    ColumnType::Int => lng(32),
                    ColumnType::Long => lng(64),
                    ColumnType::Real => lng(24),
                    ColumnType::Float => lng(53),
                    ColumnType::Numeric => match numeric_precision_scale(&cd) {
                        Some((p, _)) => lng(p),
                        None => nul(),
                    },
                    _ => nul(),
                },
                if is_num {
                    lng(2)
                } else if ct == ColumnType::Numeric {
                    lng(10)
                } else {
                    nul()
                },
                if matches!(ct, ColumnType::Short | ColumnType::Int | ColumnType::Long) {
                    lng(0)
                } else if ct == ColumnType::Numeric {
                    match numeric_precision_scale(&cd) {
                        Some((_, s)) => lng(s),
                        None => nul(),
                    }
                } else {
                    nul()
                },
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                txt("pg_catalog"),
                txt("pg_catalog"),
                txt(&pg_type_name(&cd)),
                txt("NO"),
                txt("NO"),
                txt("NEVER"),
                nul(),
                txt("NO"),
                txt("NO"),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
            ]);
        }
    }
    defs.push(("columns".into(), columns_schema, column_rows));

    let schemata_schema = vec![
        col("catalog_name", ColumnType::Symbol),
        col("schema_name", ColumnType::Symbol),
        col("schema_owner", ColumnType::Symbol),
        col("default_character_set_catalog", ColumnType::Symbol),
        col("default_character_set_name", ColumnType::Symbol),
        col("default_character_set_schema", ColumnType::Symbol),
        col("sql_path", ColumnType::Symbol),
    ];
    defs.push((
        "schemata".into(),
        schemata_schema,
        vec![
            vec![
                txt("esuyo"),
                txt("public"),
                txt("esuyo"),
                nul(),
                nul(),
                nul(),
                nul(),
            ],
            vec![
                txt("esuyo"),
                txt("information_schema"),
                txt("esuyo"),
                nul(),
                nul(),
                nul(),
                nul(),
            ],
            vec![
                txt("esuyo"),
                txt("pg_catalog"),
                txt("esuyo"),
                nul(),
                nul(),
                nul(),
                nul(),
            ],
        ],
    ));

    // --- client-introspection / monitoring views -----------------------
    defs.extend(build_compat_views(engine, users));

    // --- esuyo_replication (Phase 5a) ----------------------------------
    {
        let schema = vec![
            col("name", ColumnType::Symbol),
            col("value", ColumnType::Symbol),
            col("role", ColumnType::Symbol),
            col("term", ColumnType::Long),
            col("node_id", ColumnType::Symbol),
            col("leader", ColumnType::Symbol),
            col("applied_seq", ColumnType::Long),
            col("last_write_seq", ColumnType::Long),
            col("wal_first_seq", ColumnType::Long),
            col("wal_last_seq", ColumnType::Long),
            col("ack_mode", ColumnType::Symbol),
            col("replica_count", ColumnType::Long),
        ];
        let get = |k: &str, rows: &[(String, String)]| -> String {
            rows.iter()
                .find(|(n, _)| n == k)
                .map(|(_, v)| v.clone())
                .unwrap_or_default()
        };
        let parse_i = |s: &str| -> i64 { s.parse::<i64>().unwrap_or(0) };
        let rows: Vec<Vec<Value>> = match engine.replication() {
            Some(state) => {
                let status = state.status_rows();
                let role_s = get("role", &status);
                let term_v = parse_i(&get("term", &status));
                let node_s = get("node_id", &status);
                let leader_s = get("leader", &status);
                let applied_v = parse_i(&get("applied_seq", &status));
                let last_write_v = parse_i(&get("last_write_seq", &status));
                let first_v = parse_i(&get("wal_first_seq", &status));
                let last_v = parse_i(&get("wal_last_seq", &status));
                let ack_s = get("ack_mode", &status);
                let replicas_v = parse_i(&get("replica_count", &status));
                status
                    .iter()
                    .map(|(k, v)| {
                        vec![
                            txt(k),
                            txt(v),
                            txt(&role_s),
                            lng(term_v),
                            txt(&node_s),
                            txt(&leader_s),
                            lng(applied_v),
                            lng(last_write_v),
                            lng(first_v),
                            lng(last_v),
                            txt(&ack_s),
                            lng(replicas_v),
                        ]
                    })
                    .collect()
            }
            None => vec![vec![
                txt("role"),
                txt("standalone"),
                txt("standalone"),
                lng(0),
                txt(""),
                txt(""),
                lng(0),
                lng(0),
                lng(0),
                lng(0),
                txt("local"),
                lng(0),
            ]],
        };
        defs.push(("esuyo_replication".into(), schema, rows));
    }

    // --- pg_indexes ---------------------------------------------------
    // One row per index: constraint backing indexes (PK/UNIQUE)
    // plus every secondary CREATE INDEX definition. Pushed before
    // the empty-stub sweep below so the view carries real rows.
    {
        let mut pg_indexes_rows: Vec<Vec<Value>> = Vec::new();
        for c in &index_constraints {
            pg_indexes_rows.push(vec![
                txt("public"),
                txt(&c.table),
                txt(&c.name),
                nul(),
                txt(&format!(
                    "CREATE UNIQUE INDEX {} ON public.{} USING btree ({})",
                    c.name,
                    c.table,
                    c.columns.join(", ")
                )),
            ]);
        }
        for index in &sec_indexes {
            if is_constraint_backed(index) {
                continue;
            }
            pg_indexes_rows.push(vec![
                txt("public"),
                txt(&index.def.table),
                txt(&index.def.name),
                nul(),
                txt(&index.def.definition_sql()),
            ]);
        }
        defs.push((
            "pg_indexes".into(),
            vec![
                col("schemaname", ColumnType::Symbol),
                col("tablename", ColumnType::Symbol),
                col("indexname", ColumnType::Symbol),
                col("tablespace", ColumnType::Symbol),
                col("indexdef", ColumnType::Symbol),
            ],
            pg_indexes_rows,
        ));
    }

    // --- pg_stat_user_indexes -------------------------------------------
    // One row per secondary CREATE INDEX: cumulative seek counts
    // served by the entry-cache path (grouped-symbol `.gidx` seeks
    // are not counted here — no per-index counter exists on that
    // path — so those rows read 0 until a seek goes through the
    // secondary cache).
    {
        let mut stat_rows: Vec<Vec<Value>> = Vec::new();
        for index in sec_indexes.iter() {
            if is_constraint_backed(index) {
                continue;
            }
            let (idx_scan, idx_tup_read) = index.stats();
            stat_rows.push(vec![
                lng(table_oid(engine, &index.def.table)),
                lng(sec_oid_of(index)),
                txt("public"),
                txt(&index.def.table),
                txt(&index.def.name),
                lng(idx_scan as i64),
                lng(idx_tup_read as i64),
                nul(), // idx_tup_fetch: heap fetches not tracked separately
            ]);
        }
        defs.push((
            "pg_stat_user_indexes".into(),
            compat_view_schema("pg_stat_user_indexes").expect("schema"),
            stat_rows,
        ));
    }

    // --- pg_depend ------------------------------------------------------
    // Relation-level dependency rows: views and materialized views
    // depend on the source relations named by their defining queries;
    // backing/secondary indexes and constraints depend on their table.
    // `classid`/`refclassid` use the PostgreSQL catalog oids (1259 =
    // pg_class, 2606 = pg_constraint).
    {
        const PG_CLASS_OID: i64 = 1259;
        const PG_CONSTRAINT_OID: i64 = 2606;
        let relation_oid = |name: &str| -> Option<i64> {
            if let Some(u) = users.iter().find(|u| u.name == name) {
                return Some(u.oid);
            }
            if let Some(u) = users.iter().find(|u| u.name.eq_ignore_ascii_case(name)) {
                return Some(u.oid);
            }
            let vnames = engine.view_names();
            if let Some(v) = vnames.iter().find(|v| v.as_str() == name) {
                return Some(view_oid_assigned(v));
            }
            vnames
                .iter()
                .find(|v| v.eq_ignore_ascii_case(name))
                .map(|v| view_oid_assigned(v))
        };
        let mut dep_rows: Vec<Vec<Value>> = Vec::new();
        let mut push_dep =
            |classid: i64, objid: i64, refclassid: i64, refobjid: i64, deptype: &str| {
                if objid == 0 || refobjid == 0 || objid == refobjid {
                    return;
                }
                dep_rows.push(vec![
                    lng(classid),
                    lng(objid),
                    lng(0),
                    lng(refclassid),
                    lng(refobjid),
                    lng(0),
                    txt(deptype),
                ]);
            };
        for vname in engine.view_names() {
            let objid = view_oid_assigned(&vname);
            for src in engine.view_sources(&vname) {
                if let Some(refobjid) = relation_oid(&src) {
                    push_dep(PG_CLASS_OID, objid, PG_CLASS_OID, refobjid, "n");
                }
            }
        }
        for def in engine.all_matview_defs() {
            let Some(objid) = relation_oid(&def.name) else {
                continue;
            };
            for src in &def.sources {
                if let Some(refobjid) = relation_oid(src) {
                    push_dep(PG_CLASS_OID, objid, PG_CLASS_OID, refobjid, "n");
                }
            }
        }
        for c in &index_constraints {
            let idx_oid = index_oid_of(c);
            if let Some(refobjid) = relation_oid(&c.table) {
                push_dep(PG_CLASS_OID, idx_oid, PG_CLASS_OID, refobjid, "a");
            }
        }
        for index in sec_indexes.iter() {
            if is_constraint_backed(index) {
                continue;
            }
            if let Some(refobjid) = relation_oid(&index.def.table) {
                push_dep(PG_CLASS_OID, sec_oid_of(index), PG_CLASS_OID, refobjid, "a");
            }
        }
        for c in constraints.iter() {
            if let Some(refobjid) = relation_oid(&c.table) {
                push_dep(
                    PG_CONSTRAINT_OID,
                    constraint_oid_assigned(c),
                    PG_CLASS_OID,
                    refobjid,
                    "a",
                );
            }
        }
        defs.push((
            "pg_depend".into(),
            vec![
                col("classid", ColumnType::Long),
                col("objid", ColumnType::Long),
                col("objsubid", ColumnType::Long),
                col("refclassid", ColumnType::Long),
                col("refobjid", ColumnType::Long),
                col("refobjsubid", ColumnType::Long),
                col("deptype", ColumnType::Symbol),
            ],
            dep_rows,
        ));
    }

    // Definitions for pg_get_viewdef (psql `\d+ <view|matview>` joins
    // pg_class.oid and asks for the definition by oid). Published under
    // the same oids the pg_class rows carry.
    for def in engine.all_matview_defs() {
        if let Some(u) = users
            .iter()
            .find(|u| u.name.eq_ignore_ascii_case(&def.name))
        {
            super::super::catalog_meta::set_definition(u.oid, def.query_sql.clone());
        }
    }
    for vname in engine.view_names() {
        if let Some(sql) = engine.view_query(&vname) {
            super::super::catalog_meta::set_definition(view_oid_assigned(&vname), sql);
        }
    }

    // --- empty catalog/view stubs -------------------------------------
    // Every generated PG16 catalog (and legacy stub) not already
    // defined above gets an empty virtual table with the generated
    // header schema.
    for name in all_virtual_names() {
        if defs.iter().any(|(n, _, _)| n == name) {
            continue;
        }
        defs.push((name.to_string(), virtual_schema(name), Vec::new()));
    }

    let _ = engine;

    // Re-express every catalog def under its generated PG16 header
    // schema (header order, superset of the legacy columns): rows are
    // remapped by column name, columns the header lacks are dropped,
    // header-only columns become NULL. Views/info-schema relations
    // keep their hand-built schemas.
    defs.into_iter()
        .map(
            |(name, schema, rows)| match generated_catalog_schema(&name) {
                Some(final_schema) => {
                    let rows = reorder_rows(&schema, rows, &final_schema);
                    (name, final_schema, rows)
                }
                None => (name, schema, rows),
            },
        )
        .collect()
}
