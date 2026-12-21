//! Catalog OID uniqueness end-to-end: with several hundred tables
//! carrying a primary key, a unique constraint and secondary
//! indexes, every published OID is distinct, reflection joins
//! through `pg_class`/`pg_index`/`pg_constraint`/`pg_depend`
//! return exactly one row per object (no phantom duplicates), and
//! view/default-expression OIDs never collide with them.
//!
//! The expected row counts are derived from the DDL issued here,
//! not from the catalog implementation.

use esuyo_tsdb::{Engine, QueryResult};

fn text(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("{sql}: expected rows, got {other:?}"),
    }
}

fn scalar(engine: &Engine, sql: &str) -> String {
    let rows = text(engine, sql);
    assert_eq!(rows.len(), 1, "{sql}: expected one row, got {rows:?}");
    rows[0][0].clone().expect("non-null scalar")
}

#[test]
fn catalog_oids_unique_and_joins_phantom_free_at_300_tables() {
    let e = Engine::in_memory();
    const TABLES: usize = 300;
    // Per table: 1 PK constraint + 1 UNIQUE constraint (each with a
    // backing index) and 3 secondary indexes.
    const INDEXES_PER_TABLE: usize = 3;
    for i in 0..TABLES {
        e.execute(&format!(
            "CREATE TABLE oidt{i} (ts TIMESTAMP, a LONG, b LONG, c LONG DEFAULT 7, \
             PRIMARY KEY (a), UNIQUE (b))"
        ))
        .unwrap_or_else(|err| panic!("create oidt{i}: {err}"));
        for j in 0..INDEXES_PER_TABLE {
            e.execute(&format!("CREATE INDEX oidt{i}_s{j} ON oidt{i} (c)"))
                .unwrap_or_else(|err| panic!("create index oidt{i}_s{j}: {err}"));
        }
        e.execute(&format!("CREATE VIEW oidv{i} AS SELECT a, b FROM oidt{i}"))
            .unwrap_or_else(|err| panic!("create view oidv{i}: {err}"));
    }
    let secondary = TABLES * INDEXES_PER_TABLE;
    let backing = TABLES * 2;
    // PG 18 exposes NOT NULL as a constraint row too: per table the
    // PRIMARY KEY, the UNIQUE and the PK column's NOT NULL = 3.
    let constraints = TABLES * 3;

    // pg_class index rows: exactly the backing + secondary indexes,
    // with distinct OIDs.
    let rows = text(&e, "SELECT oid, relname FROM pg_class WHERE relkind = 'i'");
    assert_eq!(rows.len(), secondary + backing, "pg_class index rows");
    let oids: std::collections::HashSet<&str> =
        rows.iter().map(|r| r[0].as_deref().expect("oid")).collect();
    assert_eq!(oids.len(), rows.len(), "pg_class index oids distinct");

    // The pg_index JOIN pg_class shape real clients use: one row
    // per index, never a phantom duplicate from a shared OID.
    assert_eq!(
        scalar(
            &e,
            "SELECT count(*) FROM pg_index i \
             JOIN pg_class ic ON ic.oid = i.indexrelid \
             JOIN pg_class tc ON tc.oid = i.indrelid"
        ),
        (secondary + backing).to_string()
    );
    assert_eq!(
        scalar(&e, "SELECT count(DISTINCT i.indexrelid) FROM pg_index i"),
        (secondary + backing).to_string()
    );

    // Constraints: distinct OIDs, and pg_depend constraint rows
    // reference those same OIDs (classid 2606 = pg_constraint).
    let rows = text(&e, "SELECT oid FROM pg_constraint");
    assert_eq!(rows.len(), constraints, "pg_constraint rows");
    let con_oids: std::collections::HashSet<&str> =
        rows.iter().map(|r| r[0].as_deref().expect("oid")).collect();
    assert_eq!(con_oids.len(), constraints, "pg_constraint oids distinct");
    let dep_oids: std::collections::HashSet<String> =
        text(&e, "SELECT objid FROM pg_depend WHERE classid = 2606")
            .iter()
            .map(|r| r[0].clone().expect("objid"))
            .collect();
    assert_eq!(
        dep_oids.len(),
        constraints,
        "pg_depend constraint oids distinct"
    );
    for oid in &con_oids {
        assert!(
            dep_oids.contains(*oid),
            "pg_depend references pg_constraint oid {oid}"
        );
    }

    // Views and default-expression rows: OIDs distinct within
    // their catalogs and disjoint from the index OID space.
    let view_oids: std::collections::HashSet<String> = text(
        &e,
        "SELECT oid FROM pg_class WHERE relkind = 'v' AND relnamespace = 2200",
    )
    .iter()
    .map(|r| r[0].clone().expect("oid"))
    .collect();
    assert_eq!(view_oids.len(), TABLES, "user view oids distinct");
    for oid in &view_oids {
        assert!(
            !oids.contains(oid.as_str()),
            "view oid {oid} disjoint from indexes"
        );
        assert!(
            !con_oids.contains(oid.as_str()),
            "view oid {oid} disjoint from constraints"
        );
    }
    let attrdef_oids: std::collections::HashSet<String> = text(&e, "SELECT oid FROM pg_attrdef")
        .iter()
        .map(|r| r[0].clone().expect("oid"))
        .collect();
    assert_eq!(
        attrdef_oids.len(),
        TABLES,
        "one default per table, oids distinct"
    );
    for oid in &attrdef_oids {
        assert!(
            !view_oids.contains(oid),
            "attrdef oid {oid} disjoint from views"
        );
        assert!(
            !oids.contains(oid.as_str()),
            "attrdef oid {oid} disjoint from indexes"
        );
    }

    // Definition lookup by OID is unambiguous: every index has its
    // own CREATE INDEX text and no two indexes share one.
    let defs: std::collections::HashSet<String> =
        text(&e, "SELECT pg_get_indexdef(i.indexrelid) FROM pg_index i")
            .iter()
            .map(|r| r[0].clone().expect("indexdef"))
            .collect();
    assert_eq!(
        defs.len(),
        secondary + backing,
        "index definitions distinct by oid"
    );
}

/// Cross-class uniqueness: every user-object OID class published
/// together — tables, sequences, backing and secondary indexes
/// (all in `pg_class`), constraints, default-expression rows,
/// user functions and role-membership rows — is globally unique
/// across the catalogs. Before the fix, `pg_auth_members` rows
/// were numbered positionally from 900_000, inside the function
/// OID class `[900_000, 1_000_000)`, so a membership row and a
/// user function shared an OID.
#[test]
fn catalog_oids_globally_unique_across_all_user_classes() {
    let e = Engine::in_memory();
    const TABLES: usize = 600;
    for i in 0..TABLES {
        e.execute(&format!(
            "CREATE TABLE xot{i} (ts TIMESTAMP, a LONG, b LONG DEFAULT 7, c LONG, \
             s SERIAL, PRIMARY KEY (a), UNIQUE (b))"
        ))
        .unwrap_or_else(|err| panic!("create xot{i}: {err}"));
        e.execute(&format!("CREATE INDEX xot{i}_s ON xot{i} (c)"))
            .unwrap_or_else(|err| panic!("create index xot{i}_s: {err}"));
        e.execute(&format!("CREATE VIEW xov{i} AS SELECT a, b FROM xot{i}"))
            .unwrap_or_else(|err| panic!("create view xov{i}: {err}"));
        e.execute(&format!(
            "CREATE FUNCTION xof{i}(x LONG) RETURNS LONG AS $$ SELECT x + 1 $$"
        ))
        .unwrap_or_else(|err| panic!("create function xof{i}: {err}"));
    }
    e.execute("CREATE ROLE xogrp NOLOGIN").unwrap();
    for i in 0..TABLES {
        e.execute(&format!("CREATE ROLE xom{i} NOLOGIN"))
            .unwrap_or_else(|err| panic!("create role xom{i}: {err}"));
        e.execute(&format!("GRANT xogrp TO xom{i}"))
            .unwrap_or_else(|err| panic!("grant xogrp to xom{i}: {err}"));
    }

    // Collect every published OID per class. `pg_depend.objid` and
    // `pg_type.typinput`/`typoutput` are references to OIDs owned by
    // another catalog, not new OID classes, so they are not collected.
    let collect = |sql: &str| -> Vec<String> {
        text(&e, sql)
            .iter()
            .map(|r| r[0].clone().expect("oid"))
            .collect()
    };
    let classes: Vec<(&str, Vec<String>)> = vec![
        ("pg_class(all)", collect("SELECT oid FROM pg_class")),
        ("pg_constraint", collect("SELECT oid FROM pg_constraint")),
        ("pg_attrdef", collect("SELECT oid FROM pg_attrdef")),
        ("pg_proc", collect("SELECT oid FROM pg_proc")),
        (
            "pg_auth_members",
            collect("SELECT oid FROM pg_auth_members"),
        ),
    ];
    // Expected membership/function counts follow from the DDL above.
    for (name, oids) in &classes {
        let distinct: std::collections::HashSet<&String> = oids.iter().collect();
        assert_eq!(
            distinct.len(),
            oids.len(),
            "{name}: oids distinct within the class (N={})",
            oids.len()
        );
    }
    assert_eq!(
        classes
            .iter()
            .find(|(n, _)| *n == "pg_proc")
            .map(|(_, v)| v.len()),
        Some(TABLES),
        "one pg_proc row per user function"
    );
    assert_eq!(
        classes
            .iter()
            .find(|(n, _)| *n == "pg_auth_members")
            .map(|(_, v)| v.len()),
        Some(TABLES),
        "one pg_auth_members row per GRANT"
    );

    // Globally unique: no OID appears in two different classes.
    let mut owner: std::collections::HashMap<&str, &str> = std::collections::HashMap::new();
    let mut total = 0usize;
    for (name, oids) in &classes {
        for oid in oids {
            if let Some(other) = owner.insert(oid.as_str(), name) {
                panic!("oid {oid} published by both {other} and {name}");
            }
            total += 1;
        }
    }
    assert!(
        total >= 5_000,
        "cross-class check examined several thousand objects, N={total}"
    );
}

/// Documented identity-derived OID behaviour (see the USER-GUIDE
/// catalog note): dropping and recreating an identical index
/// restores its OID, while renaming its table changes it, because
/// the OID is a function of the object's identity parts.
#[test]
fn oid_identity_semantics_for_drop_recreate_and_rename() {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE rn_t (ts TIMESTAMP, a LONG, b LONG)")
        .unwrap();
    e.execute("CREATE INDEX rn_t_i ON rn_t (a)").unwrap();
    let index_oid = |e: &Engine, relname: &str| -> String {
        let rows = text(
            e,
            &format!("SELECT oid FROM pg_class WHERE relname = '{relname}'"),
        );
        assert_eq!(rows.len(), 1, "{relname}");
        rows[0][0].clone().expect("oid")
    };
    let table_oid = |e: &Engine, relname: &str| -> String {
        let rows = text(
            e,
            &format!("SELECT oid FROM pg_class WHERE relname = '{relname}' AND relkind = 'r'"),
        );
        assert_eq!(rows.len(), 1, "{relname}");
        rows[0][0].clone().expect("oid")
    };
    let first_index_oid = index_oid(&e, "rn_t_i");
    let first_table_oid = table_oid(&e, "rn_t");

    e.execute("DROP INDEX rn_t_i").unwrap();
    e.execute("CREATE INDEX rn_t_i ON rn_t (a)").unwrap();
    assert_eq!(
        index_oid(&e, "rn_t_i"),
        first_index_oid,
        "identical recreate restores the identity-derived oid"
    );

    e.execute("ALTER TABLE rn_t RENAME TO rn_t2").unwrap();
    assert_ne!(
        table_oid(&e, "rn_t2"),
        first_table_oid,
        "rename changes the identity-derived table oid (documented divergence from PG)"
    );
    assert_ne!(
        index_oid(&e, "rn_t_i"),
        first_index_oid,
        "rename changes the identity-derived index oid (documented divergence from PG)"
    );
}
