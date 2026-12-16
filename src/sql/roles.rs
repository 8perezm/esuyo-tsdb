//! Multi-user access control: roles, memberships, table/column
//! privileges, ownership, and per-session effective identity.
//!
//! Model (PostgreSQL semantics, deliberately a subset — see
//! docs/SECURITY.md and docs/USER-GUIDE.md):
//!
//! * A [`RoleCatalog`] holds roles (login/superuser flags, SCRAM-SHA-256
//!   verifiers only — never plaintext — optional MD5 verifier, connection
//!   limit, validity timestamp), role memberships (with ADMIN OPTION),
//!   table and column grants (with GRANT OPTION), object owners
//!   (tables, views, `func:<name>` functions), and `ALTER DEFAULT
//!   PRIVILEGES` rows.
//! * The catalog is durable: persisted to `<root>/.roles` (atomically
//!   rewritten on every mutation, like `.views/`), shipped in
//!   snapshots/backups as part of the data tree, and replicated as
//!   whole-catalog WAL records (kind 33, [`crate::repl::RecordKind::RoleCatalog`])
//!   — the same record rides CREATE TABLE/VIEW/FUNCTION batches to
//!   carry the new object's owner to every node.
//! * Enforcement is plan-level and per statement (see
//!   [`Engine::check_plan_privileges`]): every table a statement reads
//!   needs SELECT, every write target needs its privilege, DDL needs
//!   ownership (or superuser). The check itself is O(1) amortized per
//!   statement: the effective role set per session is cached in the
//!   session map and invalidated by the catalog version counter that
//!   every mutation bumps.
//! * Back-compat: with an empty catalog nothing is enforced and the
//!   session user is the bootstrap user (`--user`, default `esuyo`)
//!   treated as superuser — exactly today's single-user behaviour.
//!   Once any role exists, wire sessions are checked; embedded
//!   callers without a registered session keep bootstrap-superuser
//!   semantics (documented in USER-GUIDE).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::sql::value::QueryResult;

/// Privilege bits (table privileges; column grants reuse SELECT/UPDATE).
pub const PRIV_SELECT: u8 = 1;
pub const PRIV_INSERT: u8 = 2;
pub const PRIV_UPDATE: u8 = 4;
pub const PRIV_DELETE: u8 = 8;
pub const PRIV_TRUNCATE: u8 = 16;
pub const PRIV_REFERENCES: u8 = 32;
pub const PRIV_TRIGGER: u8 = 64;
pub const PRIV_ALL: u8 = 127;

/// Grantee sentinel for `PUBLIC` pseudo-role grants. R4-8: this is
/// not a valid role name (contains a control character rejected by
/// `valid_role_name`), so no user-created role can alias PUBLIC.
pub const PUBLIC_GRANTEE: &str = "\u{1}public";

/// Legacy PUBLIC sentinel used by catalogs written before R4-8.
/// Recognised only by the parser (`RoleCatalog::parse`) which rewrites
/// those grantee fields to [`PUBLIC_GRANTEE`], and rejected by
/// CREATE/ALTER ROLE.
const LEGACY_PUBLIC_GRANTEE: &str = "__esuyo_public__";

fn migrate_grantee(s: &str) -> String {
    if s == LEGACY_PUBLIC_GRANTEE {
        PUBLIC_GRANTEE.to_string()
    } else {
        s.to_string()
    }
}

/// `(key…, (bits, grant_option))` snapshots used by rename walks.
type GrantorRec3 = ((String, String, String), (u8, bool));
type GrantorRec4 = ((String, String, String, String), (u8, bool));

/// Sequence privilege bits (separate space from table privileges):
/// USAGE (nextval/currval), SELECT (currval), UPDATE (nextval/setval).
pub const SEQ_PRIV_USAGE: u8 = 1;
pub const SEQ_PRIV_SELECT: u8 = 2;
pub const SEQ_PRIV_UPDATE: u8 = 4;

/// One standalone `CREATE SEQUENCE` object. `id` is the allocator id
/// (stable hash of the name, so it survives restart/rename-free
/// reloads without consuming the role oid space).
#[derive(Debug, Clone, PartialEq)]
pub struct SequenceDef {
    pub id: u64,
    pub name: String,
    pub start: i64,
    pub increment: i64,
}

/// SCRAM iteration count for new verifiers (matches the wire default).
pub const ROLE_SCRAM_ITERATIONS: usize = 4096;

pub(crate) fn priv_name(bit: u8) -> &'static str {
    match bit {
        PRIV_SELECT => "SELECT",
        PRIV_INSERT => "INSERT",
        PRIV_UPDATE => "UPDATE",
        PRIV_DELETE => "DELETE",
        PRIV_TRUNCATE => "TRUNCATE",
        PRIV_REFERENCES => "REFERENCES",
        PRIV_TRIGGER => "TRIGGER",
        _ => "?",
    }
}

/// PostgreSQL aclitem privilege letters for a privilege bitset, in
/// the canonical `arwdDxt` order; `*` follows a letter when the
/// privilege carries WITH GRANT OPTION (e.g. `r*`).
pub(crate) fn acl_privilege_letters(bits: u8, grant_option: bool) -> String {
    let mut s = String::new();
    for (bit, ch) in [
        (PRIV_INSERT, 'a'),
        (PRIV_SELECT, 'r'),
        (PRIV_UPDATE, 'w'),
        (PRIV_DELETE, 'd'),
        (PRIV_TRUNCATE, 'D'),
        (PRIV_REFERENCES, 'x'),
        (PRIV_TRIGGER, 't'),
    ] {
        if bits & bit != 0 {
            s.push(ch);
            if grant_option {
                s.push('*');
            }
        }
    }
    s
}

fn priv_bit(name: &str) -> Option<u8> {
    Some(match name.to_ascii_uppercase().as_str() {
        "SELECT" => PRIV_SELECT,
        "INSERT" => PRIV_INSERT,
        "UPDATE" => PRIV_UPDATE,
        "DELETE" => PRIV_DELETE,
        "TRUNCATE" => PRIV_TRUNCATE,
        "REFERENCES" => PRIV_REFERENCES,
        "TRIGGER" => PRIV_TRIGGER,
        _ => return None,
    })
}

pub(crate) fn privs_to_string(bits: u8) -> String {
    let mut out: Vec<&str> = Vec::new();
    for bit in [
        PRIV_SELECT,
        PRIV_INSERT,
        PRIV_UPDATE,
        PRIV_DELETE,
        PRIV_TRUNCATE,
        PRIV_REFERENCES,
        PRIV_TRIGGER,
    ] {
        if bits & bit != 0 {
            out.push(priv_name(bit));
        }
    }
    out.join(",")
}

pub(crate) fn seq_privs_to_string(bits: u8) -> String {
    let mut out: Vec<&str> = Vec::new();
    if bits & SEQ_PRIV_USAGE != 0 {
        out.push("USAGE");
    }
    if bits & SEQ_PRIV_SELECT != 0 {
        out.push("SELECT");
    }
    if bits & SEQ_PRIV_UPDATE != 0 {
        out.push("UPDATE");
    }
    out.join(",")
}

fn parse_seq_privs(s: &str) -> u8 {
    let mut bits = 0u8;
    for p in s.split(',') {
        match p.trim() {
            "USAGE" => bits |= SEQ_PRIV_USAGE,
            "SELECT" => bits |= SEQ_PRIV_SELECT,
            "UPDATE" => bits |= SEQ_PRIV_UPDATE,
            _ => {}
        }
    }
    bits
}

fn parse_privs(s: &str) -> u8 {
    let mut bits = 0u8;
    for p in s.split(',') {
        if let Some(b) = priv_bit(p.trim()) {
            bits |= b;
        }
    }
    bits
}

/// One role definition. `verifier` is a PostgreSQL-format SCRAM-SHA-256
/// verifier string (`SCRAM-SHA-256$<iter>:<salt-b64>$<stored-b64>:<server-b64>`);
/// `md5_hex` is `hex(md5(password || username))` for MD5 wire auth.
/// Neither is ever plaintext.
#[derive(Debug, Clone, PartialEq)]
pub struct RoleDef {
    pub oid: u64,
    pub name: String,
    pub login: bool,
    pub superuser: bool,
    pub inherit: bool,
    pub createrole: bool,
    pub createdb: bool,
    pub connlimit: i64,
    pub valid_until_ns: Option<i64>,
    pub verifier: Option<String>,
    pub md5_hex: Option<String>,
}

impl RoleDef {
    fn new(oid: u64, name: &str) -> Self {
        RoleDef {
            oid,
            name: name.to_string(),
            login: false,
            superuser: false,
            inherit: true,
            createrole: false,
            createdb: false,
            connlimit: -1,
            valid_until_ns: None,
            verifier: None,
            md5_hex: None,
        }
    }

    /// PostgreSQL-format verifier for `pg_authid.rolpassword`.
    pub fn pg_verifier(&self) -> Option<String> {
        self.verifier.clone()
    }
}

/// The whole role catalog. Serialized deterministically (BTreeMaps) so
/// every node writes byte-identical `.roles` files.
#[derive(Debug, Clone, Default)]
pub struct RoleCatalog {
    pub roles: BTreeMap<String, RoleDef>,
    /// member -> (granted role -> admin_option)
    pub memberships: BTreeMap<String, BTreeMap<String, bool>>,
    /// (table, grantee) -> (privilege bits, grant_option)
    pub table_grants: BTreeMap<(String, String), (u8, bool)>,
    /// (table, column, grantee) -> (privilege bits, grant_option)
    pub column_grants: BTreeMap<(String, String, String), (u8, bool)>,
    /// object key (table/view name, or `func:<name>`) -> owner role
    pub owners: BTreeMap<String, String>,
    /// (creator role, grantee) -> privilege bits for future objects
    pub default_privs: BTreeMap<(String, String), u8>,
    /// Grantor records behind the merged grants above:
    /// (table, grantee, grantor) -> (bits, grant_option). REVOKE
    /// CASCADE/RESTRICT walks these (PostgreSQL dependency model):
    /// a non-owner grantor revokes only its own record, while the
    /// object owner / a superuser revokes every grantor's record.
    pub table_grant_grantors: BTreeMap<(String, String, String), (u8, bool)>,
    /// (table, column, grantee, grantor) -> (bits, grant_option)
    pub column_grant_grantors: BTreeMap<(String, String, String, String), (u8, bool)>,
    /// (member, granted role, grantor) -> admin_option
    pub membership_grantors: BTreeMap<(String, String, String), bool>,
    /// Standalone sequences by name (`CREATE SEQUENCE`).
    pub sequences: BTreeMap<String, SequenceDef>,
    /// (sequence, grantee) -> (SEQ_PRIV bits, grant_option)
    pub sequence_grants: BTreeMap<(String, String), (u8, bool)>,
    /// (sequence, grantee, grantor) -> (bits, grant_option)
    pub sequence_grant_grantors: BTreeMap<(String, String, String), (u8, bool)>,
    /// (function ACL key, grantee) -> grant_option. The ACL key is
    /// `func:<name>(<identity-type-list>)` (one entry per overload);
    /// ownership stays keyed by `func:<name>` as before.
    pub function_grants: BTreeMap<(String, String), bool>,
    /// Function ACL keys whose EXECUTE privilege has been explicitly
    /// managed (a GRANT/REVOKE ran): unmanaged functions keep the
    /// PostgreSQL default PUBLIC EXECUTE.
    pub function_acl_managed: BTreeSet<String>,
    pub next_oid: u64,
    /// Bumped on every mutation; per-session effective sets are cached
    /// against it (O(1) check per statement between mutations).
    pub version: u64,
}

impl RoleCatalog {
    pub fn is_empty(&self) -> bool {
        self.roles.is_empty()
    }

    pub fn serialize(&self) -> String {
        let mut out = String::from("ESUYO-ROLES-V1\n");
        out.push_str(&format!("NEXT\t{}\n", self.next_oid.max(11)));
        out.push_str(&format!("VERSION\t{}\n", self.version));
        for r in self.roles.values() {
            out.push_str(&format!(
                "ROLE\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
                r.oid,
                r.name,
                r.login as u8,
                r.superuser as u8,
                r.inherit as u8,
                r.createrole as u8,
                r.createdb as u8,
                r.connlimit,
                r.valid_until_ns.unwrap_or(-1),
                r.verifier.as_deref().unwrap_or("-"),
                r.md5_hex.as_deref().unwrap_or("-"),
            ));
        }
        for (member, granted) in &self.memberships {
            for (role, admin) in granted {
                out.push_str(&format!("MEMBER\t{member}\t{role}\t{}\n", *admin as u8));
            }
        }
        for ((table, grantee), (bits, go)) in &self.table_grants {
            out.push_str(&format!(
                "GRANT\t{table}\t{grantee}\t{}\t{}\n",
                privs_to_string(*bits),
                *go as u8
            ));
        }
        for ((table, col, grantee), (bits, go)) in &self.column_grants {
            out.push_str(&format!(
                "CGRANT\t{table}\t{col}\t{grantee}\t{}\t{}\n",
                privs_to_string(*bits),
                *go as u8
            ));
        }
        for (obj, owner) in &self.owners {
            out.push_str(&format!("OWNER\t{obj}\t{owner}\n"));
        }
        for ((creator, grantee), bits) in &self.default_privs {
            out.push_str(&format!(
                "DEFAULT\t{creator}\t{grantee}\t{}\n",
                privs_to_string(*bits)
            ));
        }
        for ((table, grantee, grantor), (bits, go)) in &self.table_grant_grantors {
            out.push_str(&format!(
                "TGRANTOR\t{table}\t{grantee}\t{grantor}\t{}\t{}\n",
                privs_to_string(*bits),
                *go as u8
            ));
        }
        for ((table, col, grantee, grantor), (bits, go)) in &self.column_grant_grantors {
            out.push_str(&format!(
                "CGRANTOR\t{table}\t{col}\t{grantee}\t{grantor}\t{}\t{}\n",
                privs_to_string(*bits),
                *go as u8
            ));
        }
        for ((member, role, grantor), admin) in &self.membership_grantors {
            out.push_str(&format!(
                "MGRANTOR\t{member}\t{role}\t{grantor}\t{}\n",
                *admin as u8
            ));
        }
        for s in self.sequences.values() {
            out.push_str(&format!(
                "SEQ\t{}\t{}\t{}\t{}\n",
                s.name, s.id, s.start, s.increment
            ));
        }
        for ((seq, grantee), (bits, go)) in &self.sequence_grants {
            out.push_str(&format!(
                "SEQGRANT\t{seq}\t{grantee}\t{}\t{}\n",
                seq_privs_to_string(*bits),
                *go as u8
            ));
        }
        for ((seq, grantee, grantor), (bits, go)) in &self.sequence_grant_grantors {
            out.push_str(&format!(
                "SEQGRANTOR\t{seq}\t{grantee}\t{grantor}\t{}\t{}\n",
                seq_privs_to_string(*bits),
                *go as u8
            ));
        }
        for key in &self.function_acl_managed {
            out.push_str(&format!("FUNCMANAGED\t{key}\n"));
        }
        for ((key, grantee), go) in &self.function_grants {
            out.push_str(&format!("FUNCGRANT\t{key}\t{grantee}\t{}\n", *go as u8));
        }
        out
    }

    /// Parse a serialized catalog. Returns `None` on any malformed line
    /// (callers warn and start empty, mirroring `.views/` loading).
    pub fn parse(text: &str) -> Option<RoleCatalog> {
        let mut cat = RoleCatalog {
            next_oid: 11,
            ..Default::default()
        };
        let mut lines = text.lines();
        if lines.next()? != "ESUYO-ROLES-V1" {
            return None;
        }
        for line in lines {
            if line.is_empty() {
                continue;
            }
            let f: Vec<&str> = line.split('\t').collect();
            match f[0] {
                "NEXT" => cat.next_oid = f.get(1)?.parse().ok()?,
                "VERSION" => cat.version = f.get(1)?.parse().ok()?,
                "ROLE" => {
                    if f.len() != 12 {
                        return None;
                    }
                    let parse_ns = |s: &str| -> Option<i64> { s.parse().ok() };
                    let valid = parse_ns(f[9])?;
                    let role = RoleDef {
                        oid: f[1].parse().ok()?,
                        name: f[2].to_string(),
                        login: f[3] == "1",
                        superuser: f[4] == "1",
                        inherit: f[5] == "1",
                        createrole: f[6] == "1",
                        createdb: f[7] == "1",
                        connlimit: f[8].parse().ok()?,
                        valid_until_ns: if valid < 0 { None } else { Some(valid) },
                        verifier: if f[10] == "-" {
                            None
                        } else {
                            Some(f[10].to_string())
                        },
                        md5_hex: if f[11] == "-" {
                            None
                        } else {
                            Some(f[11].to_string())
                        },
                    };
                    // R4-8 migration: a legacy catalog could contain a
                    // real role named `__esuyo_public__`, which was
                    // indistinguishable from the PUBLIC sentinel.
                    // Drop that ambiguous role row; every legacy
                    // sentinel grantee is migrated to PUBLIC below.
                    if role.name != LEGACY_PUBLIC_GRANTEE {
                        cat.roles.insert(role.name.clone(), role);
                    }
                }
                "MEMBER" => {
                    if f.len() != 4 {
                        return None;
                    }
                    cat.memberships
                        .entry(f[1].to_string())
                        .or_default()
                        .insert(f[2].to_string(), f[3] == "1");
                }
                "GRANT" => {
                    if f.len() != 5 {
                        return None;
                    }
                    cat.table_grants.insert(
                        (f[1].to_string(), migrate_grantee(f[2])),
                        (parse_privs(f[3]), f[4] == "1"),
                    );
                }
                "CGRANT" => {
                    if f.len() != 6 {
                        return None;
                    }
                    cat.column_grants.insert(
                        (f[1].to_string(), f[2].to_string(), migrate_grantee(f[3])),
                        (parse_privs(f[4]), f[5] == "1"),
                    );
                }
                "OWNER" => {
                    if f.len() != 3 {
                        return None;
                    }
                    cat.owners.insert(f[1].to_string(), f[2].to_string());
                }
                "DEFAULT" => {
                    if f.len() != 4 {
                        return None;
                    }
                    cat.default_privs
                        .insert((f[1].to_string(), migrate_grantee(f[2])), parse_privs(f[3]));
                }
                "TGRANTOR" => {
                    if f.len() != 6 {
                        return None;
                    }
                    cat.table_grant_grantors.insert(
                        (f[1].to_string(), migrate_grantee(f[2]), f[3].to_string()),
                        (parse_privs(f[4]), f[5] == "1"),
                    );
                }
                "CGRANTOR" => {
                    if f.len() != 7 {
                        return None;
                    }
                    cat.column_grant_grantors.insert(
                        (
                            f[1].to_string(),
                            f[2].to_string(),
                            migrate_grantee(f[3]),
                            f[4].to_string(),
                        ),
                        (parse_privs(f[5]), f[6] == "1"),
                    );
                }
                "MGRANTOR" => {
                    if f.len() != 5 {
                        return None;
                    }
                    cat.membership_grantors.insert(
                        (f[1].to_string(), f[2].to_string(), f[3].to_string()),
                        f[4] == "1",
                    );
                }
                "SEQ" => {
                    if f.len() != 5 {
                        return None;
                    }
                    let def = SequenceDef {
                        name: f[1].to_string(),
                        id: f[2].parse().ok()?,
                        start: f[3].parse().ok()?,
                        increment: f[4].parse().ok()?,
                    };
                    cat.sequences.insert(def.name.clone(), def);
                }
                "SEQGRANT" => {
                    if f.len() != 5 {
                        return None;
                    }
                    cat.sequence_grants.insert(
                        (f[1].to_string(), migrate_grantee(f[2])),
                        (parse_seq_privs(f[3]), f[4] == "1"),
                    );
                }
                "SEQGRANTOR" => {
                    if f.len() != 6 {
                        return None;
                    }
                    cat.sequence_grant_grantors.insert(
                        (f[1].to_string(), migrate_grantee(f[2]), f[3].to_string()),
                        (parse_seq_privs(f[4]), f[5] == "1"),
                    );
                }
                "FUNCMANAGED" => {
                    if f.len() != 2 {
                        return None;
                    }
                    cat.function_acl_managed.insert(f[1].to_string());
                }
                "FUNCGRANT" => {
                    if f.len() != 4 {
                        return None;
                    }
                    cat.function_grants
                        .insert((f[1].to_string(), migrate_grantee(f[2])), f[3] == "1");
                }
                _ => return None,
            }
        }
        cat.synthesize_legacy_grantors();
        Some(cat)
    }

    /// Backfill grantor records for merged grants that predate them
    /// (catalogs written before grantor tracking): attribute the
    /// grant to the object owner (or the conventional bootstrap
    /// name), which preserves owner/superuser revoke semantics.
    fn synthesize_legacy_grantors(&mut self) {
        let table_keys: Vec<(String, String)> = self.table_grants.keys().cloned().collect();
        for (t, g) in table_keys {
            let has = self
                .table_grant_grantors
                .keys()
                .any(|(tt, gg, _)| tt == &t && gg == &g);
            if !has {
                if let Some(v) = self.table_grants.get(&(t.clone(), g.clone())).copied() {
                    let grantor = self
                        .owners
                        .get(&t)
                        .cloned()
                        .unwrap_or_else(|| "esuyo".to_string());
                    self.table_grant_grantors.insert((t, g, grantor), v);
                }
            }
        }
        let col_keys: Vec<(String, String, String)> = self.column_grants.keys().cloned().collect();
        for (t, c, g) in col_keys {
            let has = self
                .column_grant_grantors
                .keys()
                .any(|(tt, cc, gg, _)| tt == &t && cc == &c && gg == &g);
            if !has {
                if let Some(v) = self
                    .column_grants
                    .get(&(t.clone(), c.clone(), g.clone()))
                    .copied()
                {
                    let grantor = self
                        .owners
                        .get(&t)
                        .cloned()
                        .unwrap_or_else(|| "esuyo".to_string());
                    self.column_grant_grantors.insert((t, c, g, grantor), v);
                }
            }
        }
        let mem_keys: Vec<(String, String)> = self
            .memberships
            .iter()
            .flat_map(|(m, gs)| gs.keys().map(move |r| (m.clone(), r.clone())))
            .collect();
        for (m, r) in mem_keys {
            let has = self
                .membership_grantors
                .keys()
                .any(|(mm, rr, _)| mm == &m && rr == &r);
            if !has {
                let admin = self
                    .memberships
                    .get(&m)
                    .and_then(|gs| gs.get(&r))
                    .copied()
                    .unwrap_or(false);
                self.membership_grantors.insert((m, r.clone(), r), admin);
            }
        }
        let seq_keys: Vec<(String, String)> = self.sequence_grants.keys().cloned().collect();
        for (s, g) in seq_keys {
            let has = self
                .sequence_grant_grantors
                .keys()
                .any(|(ss, gg, _)| ss == &s && gg == &g);
            if !has {
                if let Some(v) = self.sequence_grants.get(&(s.clone(), g.clone())).copied() {
                    let grantor = self
                        .owners
                        .get(&s)
                        .cloned()
                        .unwrap_or_else(|| "esuyo".to_string());
                    self.sequence_grant_grantors.insert((s, g, grantor), v);
                }
            }
        }
    }

    /// Effective role set for `current` (transitive membership closure
    /// honouring each member role's INHERIT flag), plus whether the
    /// role itself is a superuser. PostgreSQL role attributes
    /// (SUPERUSER, CREATEROLE, CREATEDB, REPLICATION, BYPASSRLS) are
    /// attributes of the role itself and are never inherited through
    /// INHERIT membership (a member may still SET ROLE to assume a
    /// superuser role). Unknown names yield just themselves.
    pub fn effective_set(&self, current: &str) -> (BTreeSet<String>, bool) {
        let mut set: BTreeSet<String> = BTreeSet::new();
        let mut stack = vec![current.to_string()];
        let superuser = self.roles.get(current).is_some_and(|d| d.superuser);
        while let Some(r) = stack.pop() {
            if !set.insert(r.clone()) {
                continue;
            }
            let Some(def) = self.roles.get(&r) else {
                continue;
            };
            if def.inherit {
                if let Some(granted) = self.memberships.get(&r) {
                    for g in granted.keys() {
                        if !set.contains(g) {
                            stack.push(g.clone());
                        }
                    }
                }
            }
        }
        (set, superuser)
    }

    /// Whether `role` is (transitively) a member of `target` or equal.
    pub fn is_member_of(&self, role: &str, target: &str) -> bool {
        if role == target {
            return true;
        }
        let (set, _) = self.effective_set(role);
        set.contains(target)
    }

    /// Transitive membership ignoring every role's INHERIT flag —
    /// the `SET ROLE` permission test (PostgreSQL: NOINHERIT only
    /// suppresses automatic privilege inheritance, never the right
    /// to switch to a role one is a member of, directly or through
    /// intermediate memberships).
    pub fn is_member_of_any_inherit(&self, role: &str, target: &str) -> bool {
        if role == target {
            return true;
        }
        let mut seen: BTreeSet<String> = BTreeSet::new();
        let mut stack = vec![role.to_string()];
        while let Some(r) = stack.pop() {
            if !seen.insert(r.clone()) {
                continue;
            }
            if let Some(granted) = self.memberships.get(&r) {
                for g in granted.keys() {
                    if g == target {
                        return true;
                    }
                    stack.push(g.clone());
                }
            }
        }
        false
    }

    // -- grantor-record recomputation + REVOKE CASCADE -----------------
    //
    // Merged grants (`table_grants` etc.) are the union of the
    // per-grantor records. REVOKE removes records (all grantors for
    // the object owner / a superuser, only the executor's own
    // records otherwise — PostgreSQL semantics, verified against a
    // PG 18 oracle incl. diamonds), then CASCADE propagates the
    // loss to grants made *by* the losing grantee, transitively;
    // RESTRICT (the default) refuses with 2BP01 when any dependent
    // grant exists.

    fn table_grant_bits_go(&self, t: &str, g: &str) -> (u8, u8) {
        let mut bits = 0u8;
        let mut go = 0u8;
        let mut any = false;
        for ((tt, gg, _), (b, o)) in &self.table_grant_grantors {
            if tt == t && gg == g {
                any = true;
                bits |= b;
                if *o {
                    go |= b;
                }
            }
        }
        if !any {
            if let Some((b, o)) = self.table_grants.get(&(t.to_string(), g.to_string())) {
                return (*b, if *o { *b } else { 0 });
            }
        }
        (bits, go)
    }

    fn recompute_table_grant(&mut self, t: &str, g: &str) {
        if !self
            .table_grant_grantors
            .keys()
            .any(|(tt, gg, _)| tt == t && gg == g)
        {
            // No records left: the merged entry must go too (revoke
            // paths synthesize a record for legacy merged grants
            // before removing, so "no records" here means revoked).
            self.table_grants.remove(&(t.to_string(), g.to_string()));
            return;
        }
        let (bits, go) = self.table_grant_bits_go(t, g);
        if bits == 0 && go == 0 {
            self.table_grants.remove(&(t.to_string(), g.to_string()));
        } else {
            self.table_grants
                .insert((t.to_string(), g.to_string()), (bits, go != 0));
        }
    }

    fn column_grant_bits_go(&self, t: &str, c: &str, g: &str) -> (u8, u8) {
        let mut bits = 0u8;
        let mut go = 0u8;
        let mut any = false;
        for ((tt, cc, gg, _), (b, o)) in &self.column_grant_grantors {
            if tt == t && cc == c && gg == g {
                any = true;
                bits |= b;
                if *o {
                    go |= b;
                }
            }
        }
        if !any {
            if let Some((b, o)) =
                self.column_grants
                    .get(&(t.to_string(), c.to_string(), g.to_string()))
            {
                return (*b, if *o { *b } else { 0 });
            }
        }
        (bits, go)
    }

    fn recompute_column_grant(&mut self, t: &str, c: &str, g: &str) {
        if !self
            .column_grant_grantors
            .keys()
            .any(|(tt, cc, gg, _)| tt == t && cc == c && gg == g)
        {
            self.column_grants
                .remove(&(t.to_string(), c.to_string(), g.to_string()));
            return;
        }
        let (bits, go) = self.column_grant_bits_go(t, c, g);
        if bits == 0 && go == 0 {
            self.column_grants
                .remove(&(t.to_string(), c.to_string(), g.to_string()));
        } else {
            self.column_grants.insert(
                (t.to_string(), c.to_string(), g.to_string()),
                (bits, go != 0),
            );
        }
    }

    fn sequence_grant_bits_go(&self, s: &str, g: &str) -> (u8, u8) {
        let mut bits = 0u8;
        let mut go = 0u8;
        let mut any = false;
        for ((ss, gg, _), (b, o)) in &self.sequence_grant_grantors {
            if ss == s && gg == g {
                any = true;
                bits |= b;
                if *o {
                    go |= b;
                }
            }
        }
        if !any {
            if let Some((b, o)) = self.sequence_grants.get(&(s.to_string(), g.to_string())) {
                return (*b, if *o { *b } else { 0 });
            }
        }
        (bits, go)
    }

    fn recompute_sequence_grant(&mut self, s: &str, g: &str) {
        if !self
            .sequence_grant_grantors
            .keys()
            .any(|(ss, gg, _)| ss == s && gg == g)
        {
            self.sequence_grants.remove(&(s.to_string(), g.to_string()));
            return;
        }
        let (bits, go) = self.sequence_grant_bits_go(s, g);
        if bits == 0 && go == 0 {
            self.sequence_grants.remove(&(s.to_string(), g.to_string()));
        } else {
            self.sequence_grants
                .insert((s.to_string(), g.to_string()), (bits, go != 0));
        }
    }

    fn recompute_membership(&mut self, member: &str, role: &str) {
        let has_records = self
            .membership_grantors
            .keys()
            .any(|(m, r, _)| m == member && r == role);
        if !has_records {
            if let Some(granted) = self.memberships.get_mut(member) {
                granted.remove(role);
            }
            if self.memberships.get(member).is_some_and(|g| g.is_empty()) {
                self.memberships.remove(member);
            }
            return;
        }
        let admin = self
            .membership_grantors
            .iter()
            .any(|((m, r, _), a)| m == member && r == role && *a);
        let any = self
            .membership_grantors
            .keys()
            .any(|(m, r, _)| m == member && r == role);
        match self.memberships.get_mut(member) {
            Some(granted) => {
                if any {
                    granted.insert(role.to_string(), admin);
                } else {
                    granted.remove(role);
                }
            }
            None => {
                if any {
                    self.memberships
                        .entry(member.to_string())
                        .or_default()
                        .insert(role.to_string(), admin);
                }
            }
        }
        if self.memberships.get(member).is_some_and(|g| g.is_empty()) {
            self.memberships.remove(member);
        }
    }

    fn membership_edge_admin(&self, member: &str, role: &str) -> (bool, bool) {
        let has_records = self
            .membership_grantors
            .keys()
            .any(|(m, r, _)| m == member && r == role);
        if has_records {
            let edge = self
                .membership_grantors
                .keys()
                .any(|(m, r, _)| m == member && r == role);
            let admin = self
                .membership_grantors
                .iter()
                .any(|((m, r, _), a)| m == member && r == role && *a);
            (edge, admin)
        } else {
            match self.memberships.get(member).and_then(|g| g.get(role)) {
                Some(a) => (true, *a),
                None => (false, false),
            }
        }
    }

    /// REVOKE one table privilege (or its GRANT OPTION) from `g`,
    /// cascading to grants made by `g` when `cascade` is set.
    #[allow(clippy::too_many_arguments)]
    fn revoke_table_grant_cascade(
        &mut self,
        t: &str,
        g: &str,
        bits: u8,
        grant_option_for: bool,
        cascade: bool,
        executor_all: bool,
        executor: &str,
    ) -> Result<()> {
        // Legacy merged grant without records: synthesize one record
        // attributed to the owner so the walk below has a node.
        if !self
            .table_grant_grantors
            .keys()
            .any(|(tt, gg, _)| tt == t && gg == g)
        {
            if let Some(v) = self
                .table_grants
                .get(&(t.to_string(), g.to_string()))
                .copied()
            {
                let grantor = self
                    .owners
                    .get(t)
                    .cloned()
                    .unwrap_or_else(|| "esuyo".to_string());
                self.table_grant_grantors
                    .insert((t.to_string(), g.to_string(), grantor), v);
            }
        }
        let has_dependents = self
            .table_grant_grantors
            .iter()
            .any(|((_, _, grantor), (rbits, _))| grantor == g && rbits & bits != 0);
        if has_dependents && !cascade {
            return Err(Error::DependentColumn(
                "dependent privileges exist".to_string(),
            ));
        }
        let (before_bits, before_go) = self.table_grant_bits_go(t, g);
        let keys: Vec<(String, String, String)> = self
            .table_grant_grantors
            .keys()
            .filter(|(tt, gg, grantor)| tt == t && gg == g && (executor_all || grantor == executor))
            .cloned()
            .collect();
        for k in keys {
            if grant_option_for {
                if let Some(rec) = self.table_grant_grantors.get_mut(&k) {
                    rec.1 = false;
                }
            } else if let Some(rec) = self.table_grant_grantors.get_mut(&k) {
                rec.0 &= !bits;
            }
            if !grant_option_for && self.table_grant_grantors.get(&k).is_some_and(|r| r.0 == 0) {
                self.table_grant_grantors.remove(&k);
            }
        }
        self.recompute_table_grant(t, g);
        let (after_bits, after_go) = self.table_grant_bits_go(t, g);
        let mut pending: Vec<(String, u8)> = vec![(
            g.to_string(),
            (before_bits & !after_bits) | (before_go & !after_go),
        )];
        let mut processed: BTreeMap<String, u8> = BTreeMap::new();
        while let Some((holder, loss)) = pending.pop() {
            if loss == 0 {
                continue;
            }
            let done = processed.entry(holder.clone()).or_default();
            if *done & loss == loss {
                continue;
            }
            *done |= loss;
            let downstream: Vec<String> = self
                .table_grant_grantors
                .iter()
                .filter(|((tt, _, grantor), (rbits, _))| {
                    tt == t && grantor == &holder && rbits & loss != 0
                })
                .map(|((_, gg, _), _)| gg.clone())
                .collect();
            for g2 in downstream {
                if g2 == holder {
                    continue;
                }
                let (bb, bg) = self.table_grant_bits_go(t, &g2);
                let key = (t.to_string(), g2.clone(), holder.clone());
                if let Some(rec) = self.table_grant_grantors.get_mut(&key) {
                    rec.0 &= !loss;
                }
                if self
                    .table_grant_grantors
                    .get(&key)
                    .is_some_and(|r| r.0 == 0)
                {
                    self.table_grant_grantors.remove(&key);
                }
                self.recompute_table_grant(t, &g2);
                let (ab, ag) = self.table_grant_bits_go(t, &g2);
                let nl = (bb & !ab) | (bg & !ag);
                if nl != 0 {
                    pending.push((g2, nl));
                }
            }
        }
        Ok(())
    }

    /// Column-grant twin of [`Self::revoke_table_grant_cascade`].
    #[allow(clippy::too_many_arguments)]
    fn revoke_column_grant_cascade(
        &mut self,
        t: &str,
        c: &str,
        g: &str,
        bits: u8,
        grant_option_for: bool,
        cascade: bool,
        executor_all: bool,
        executor: &str,
    ) -> Result<()> {
        if !self
            .column_grant_grantors
            .keys()
            .any(|(tt, cc, gg, _)| tt == t && cc == c && gg == g)
        {
            if let Some(v) = self
                .column_grants
                .get(&(t.to_string(), c.to_string(), g.to_string()))
                .copied()
            {
                let grantor = self
                    .owners
                    .get(t)
                    .cloned()
                    .unwrap_or_else(|| "esuyo".to_string());
                self.column_grant_grantors
                    .insert((t.to_string(), c.to_string(), g.to_string(), grantor), v);
            }
        }
        let has_dependents =
            self.column_grant_grantors
                .iter()
                .any(|((tt, cc, _, grantor), (rbits, _))| {
                    tt == t && cc == c && grantor == g && rbits & bits != 0
                });
        if has_dependents && !cascade {
            return Err(Error::DependentColumn(
                "dependent privileges exist".to_string(),
            ));
        }
        let (before_bits, before_go) = self.column_grant_bits_go(t, c, g);
        let keys: Vec<(String, String, String, String)> = self
            .column_grant_grantors
            .keys()
            .filter(|(tt, cc, gg, grantor)| {
                tt == t && cc == c && gg == g && (executor_all || grantor == executor)
            })
            .cloned()
            .collect();
        for k in keys {
            if grant_option_for {
                if let Some(rec) = self.column_grant_grantors.get_mut(&k) {
                    rec.1 = false;
                }
            } else if let Some(rec) = self.column_grant_grantors.get_mut(&k) {
                rec.0 &= !bits;
            }
            if !grant_option_for && self.column_grant_grantors.get(&k).is_some_and(|r| r.0 == 0) {
                self.column_grant_grantors.remove(&k);
            }
        }
        self.recompute_column_grant(t, c, g);
        let (after_bits, after_go) = self.column_grant_bits_go(t, c, g);
        let mut pending: Vec<(String, u8)> = vec![(
            g.to_string(),
            (before_bits & !after_bits) | (before_go & !after_go),
        )];
        let mut processed: BTreeMap<String, u8> = BTreeMap::new();
        while let Some((holder, loss)) = pending.pop() {
            if loss == 0 {
                continue;
            }
            let done = processed.entry(holder.clone()).or_default();
            if *done & loss == loss {
                continue;
            }
            *done |= loss;
            let downstream: Vec<String> = self
                .column_grant_grantors
                .iter()
                .filter(|((tt, cc, _, grantor), (rbits, _))| {
                    tt == t && cc == c && grantor == &holder && rbits & loss != 0
                })
                .map(|((_, _, gg, _), _)| gg.clone())
                .collect();
            for g2 in downstream {
                if g2 == holder {
                    continue;
                }
                let (bb, bg) = self.column_grant_bits_go(t, c, &g2);
                let key = (t.to_string(), c.to_string(), g2.clone(), holder.clone());
                if let Some(rec) = self.column_grant_grantors.get_mut(&key) {
                    rec.0 &= !loss;
                }
                if self
                    .column_grant_grantors
                    .get(&key)
                    .is_some_and(|r| r.0 == 0)
                {
                    self.column_grant_grantors.remove(&key);
                }
                self.recompute_column_grant(t, c, &g2);
                let (ab, ag) = self.column_grant_bits_go(t, c, &g2);
                let nl = (bb & !ab) | (bg & !ag);
                if nl != 0 {
                    pending.push((g2, nl));
                }
            }
        }
        Ok(())
    }

    /// Sequence-grant twin of [`Self::revoke_table_grant_cascade`].
    #[allow(clippy::too_many_arguments)]
    fn revoke_sequence_grant_cascade(
        &mut self,
        s: &str,
        g: &str,
        bits: u8,
        grant_option_for: bool,
        cascade: bool,
        executor_all: bool,
        executor: &str,
    ) -> Result<()> {
        if !self
            .sequence_grant_grantors
            .keys()
            .any(|(ss, gg, _)| ss == s && gg == g)
        {
            if let Some(v) = self
                .sequence_grants
                .get(&(s.to_string(), g.to_string()))
                .copied()
            {
                let grantor = self
                    .owners
                    .get(s)
                    .cloned()
                    .unwrap_or_else(|| "esuyo".to_string());
                self.sequence_grant_grantors
                    .insert((s.to_string(), g.to_string(), grantor), v);
            }
        }
        let has_dependents = self
            .sequence_grant_grantors
            .iter()
            .any(|((_, _, grantor), (rbits, _))| grantor == g && rbits & bits != 0);
        if has_dependents && !cascade {
            return Err(Error::DependentColumn(
                "dependent privileges exist".to_string(),
            ));
        }
        let (before_bits, before_go) = self.sequence_grant_bits_go(s, g);
        let keys: Vec<(String, String, String)> = self
            .sequence_grant_grantors
            .keys()
            .filter(|(ss, gg, grantor)| ss == s && gg == g && (executor_all || grantor == executor))
            .cloned()
            .collect();
        for k in keys {
            if grant_option_for {
                if let Some(rec) = self.sequence_grant_grantors.get_mut(&k) {
                    rec.1 = false;
                }
            } else if let Some(rec) = self.sequence_grant_grantors.get_mut(&k) {
                rec.0 &= !bits;
            }
            if !grant_option_for
                && self
                    .sequence_grant_grantors
                    .get(&k)
                    .is_some_and(|r| r.0 == 0)
            {
                self.sequence_grant_grantors.remove(&k);
            }
        }
        self.recompute_sequence_grant(s, g);
        let (after_bits, after_go) = self.sequence_grant_bits_go(s, g);
        let mut pending: Vec<(String, u8)> = vec![(
            g.to_string(),
            (before_bits & !after_bits) | (before_go & !after_go),
        )];
        let mut processed: BTreeMap<String, u8> = BTreeMap::new();
        while let Some((holder, loss)) = pending.pop() {
            if loss == 0 {
                continue;
            }
            let done = processed.entry(holder.clone()).or_default();
            if *done & loss == loss {
                continue;
            }
            *done |= loss;
            let downstream: Vec<String> = self
                .sequence_grant_grantors
                .iter()
                .filter(|((ss, _, grantor), (rbits, _))| {
                    ss == s && grantor == &holder && rbits & loss != 0
                })
                .map(|((_, gg, _), _)| gg.clone())
                .collect();
            for g2 in downstream {
                if g2 == holder {
                    continue;
                }
                let (bb, bg) = self.sequence_grant_bits_go(s, &g2);
                let key = (s.to_string(), g2.clone(), holder.clone());
                if let Some(rec) = self.sequence_grant_grantors.get_mut(&key) {
                    rec.0 &= !loss;
                }
                if self
                    .sequence_grant_grantors
                    .get(&key)
                    .is_some_and(|r| r.0 == 0)
                {
                    self.sequence_grant_grantors.remove(&key);
                }
                self.recompute_sequence_grant(s, &g2);
                let (ab, ag) = self.sequence_grant_bits_go(s, &g2);
                let nl = (bb & !ab) | (bg & !ag);
                if nl != 0 {
                    pending.push((g2, nl));
                }
            }
        }
        Ok(())
    }

    /// REVOKE a role membership (or its ADMIN OPTION) from `member`,
    /// cascading to memberships granted *by* `member` in the same
    /// role, transitively.
    fn revoke_membership_cascade(
        &mut self,
        member: &str,
        role: &str,
        admin_option_for: bool,
        cascade: bool,
        executor_all: bool,
        executor: &str,
    ) -> Result<()> {
        if !self
            .membership_grantors
            .keys()
            .any(|(m, r, _)| m == member && r == role)
        {
            let (edge, admin) = self.membership_edge_admin(member, role);
            if edge {
                self.membership_grantors.insert(
                    (member.to_string(), role.to_string(), role.to_string()),
                    admin,
                );
            }
        }
        let has_dependents = self
            .membership_grantors
            .keys()
            .any(|(_, r, grantor)| r == role && grantor == member);
        if has_dependents && !cascade {
            return Err(Error::DependentColumn(
                "dependent privileges exist".to_string(),
            ));
        }
        let (before_edge, before_admin) = self.membership_edge_admin(member, role);
        let keys: Vec<(String, String, String)> = self
            .membership_grantors
            .keys()
            .filter(|(m, r, grantor)| {
                m == member && r == role && (executor_all || grantor == executor)
            })
            .cloned()
            .collect();
        for k in keys {
            if admin_option_for {
                if let Some(rec) = self.membership_grantors.get_mut(&k) {
                    *rec = false;
                }
            } else {
                self.membership_grantors.remove(&k);
            }
        }
        self.recompute_membership(member, role);
        let (after_edge, after_admin) = self.membership_edge_admin(member, role);
        let mut pending: Vec<String> = Vec::new();
        if (before_edge && !after_edge) || (before_admin && !after_admin) {
            pending.push(member.to_string());
        }
        let mut processed: BTreeSet<String> = BTreeSet::new();
        while let Some(holder) = pending.pop() {
            if !processed.insert(holder.clone()) {
                continue;
            }
            let downstream: Vec<String> = self
                .membership_grantors
                .keys()
                .filter(|(_, r, grantor)| r == role && grantor == &holder)
                .map(|(m, _, _)| m.clone())
                .collect();
            for m2 in downstream {
                if m2 == holder {
                    continue;
                }
                let (be, _) = self.membership_edge_admin(&m2, role);
                self.membership_grantors
                    .remove(&(m2.clone(), role.to_string(), holder.clone()));
                self.recompute_membership(&m2, role);
                let (ae, _) = self.membership_edge_admin(&m2, role);
                if be && !ae {
                    pending.push(m2);
                }
            }
        }
        Ok(())
    }

    /// ADMIN OPTION edges: roles `user` may grant/revoke (direct edges
    /// only, superusers handled by callers).
    pub fn admin_roles(&self, user: &str) -> BTreeSet<String> {
        self.memberships
            .get(user)
            .map(|m| {
                m.iter()
                    .filter(|(_, a)| **a)
                    .map(|(r, _)| r.clone())
                    .collect()
            })
            .unwrap_or_default()
    }
}

// ---------------------------------------------------------------------------
// Password verifiers (SCRAM-SHA-256 + MD5 inner hash)
// ---------------------------------------------------------------------------

pub(crate) fn hex_encode(data: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(data.len() * 2);
    for b in data {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0xf) as usize] as char);
    }
    out
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub(crate) fn b64_encode(data: &[u8]) -> String {
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
        out.push(B64[(n >> 18) as usize & 63] as char);
        out.push(B64[(n >> 12) as usize & 63] as char);
        if chunk.len() > 1 {
            out.push(B64[(n >> 6) as usize & 63] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(B64[n as usize & 63] as char);
        } else {
            out.push('=');
        }
    }
    out
}

pub(crate) fn b64_decode(s: &str) -> Option<Vec<u8>> {
    let mut vals = Vec::new();
    for c in s.bytes() {
        if c == b'=' {
            break;
        }
        let v = B64.iter().position(|&b| b == c)?;
        vals.push(v as u32);
    }
    let mut out = Vec::new();
    for chunk in vals.chunks(4) {
        let mut n: u32 = 0;
        for (i, v) in chunk.iter().enumerate() {
            n |= v << (18 - 6 * i);
        }
        out.push((n >> 16) as u8);
        if chunk.len() > 2 {
            out.push((n >> 8) as u8);
        }
        if chunk.len() > 3 {
            out.push(n as u8);
        }
    }
    Some(out)
}

/// Constant-time byte equality.
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    crate::rng::constant_time_eq(a, b)
}

/// Parsed SCRAM verifier components.
#[derive(Debug, Clone)]
pub struct ScramParts {
    pub salt: Vec<u8>,
    pub iterations: usize,
    pub stored_key: Vec<u8>,
    pub server_key: Vec<u8>,
}

pub fn parse_verifier(verifier: &str) -> Option<ScramParts> {
    // SCRAM-SHA-256$<iter>:<salt-b64>$<stored-b64>:<server-b64>
    let rest = verifier.strip_prefix("SCRAM-SHA-256$")?;
    let (iter_salt, keys) = rest.split_once('$')?;
    let (iter_s, salt_b64) = iter_salt.split_once(':')?;
    let (stored_b64, server_b64) = keys.split_once(':')?;
    Some(ScramParts {
        salt: b64_decode(salt_b64)?,
        iterations: iter_s.parse().ok()?,
        stored_key: b64_decode(stored_b64)?,
        server_key: b64_decode(server_b64)?,
    })
}

pub fn format_verifier(parts: &ScramParts) -> String {
    format!(
        "SCRAM-SHA-256${}:{}${}:{}",
        parts.iterations,
        b64_encode(&parts.salt),
        b64_encode(&parts.stored_key),
        b64_encode(&parts.server_key)
    )
}

/// RFC 4013 SASLprep for passwords, matching PostgreSQL's
/// `pg_saslprep`: normalize for SCRAM/cleartext comparison and fall back
/// to the original string when the input is prohibited/unassigned (as
/// PostgreSQL does so clients that skip SASLprep still interoperate).
#[cfg(feature = "server")]
pub fn saslprep_password(password: &str) -> String {
    match stringprep::saslprep(password) {
        Ok(prep) => prep.into_owned(),
        Err(_) => password.to_string(),
    }
}

#[cfg(feature = "server")]
fn saslprep_candidate_bytes(candidate: &[u8]) -> Vec<u8> {
    match std::str::from_utf8(candidate) {
        Ok(s) => saslprep_password(s).into_bytes(),
        Err(_) => candidate.to_vec(),
    }
}

/// Compare a presented cleartext password against a configured
/// plaintext password with SASLprep applied to both sides (constant
/// time).
#[cfg(feature = "server")]
pub fn cleartext_password_matches(expected_plain: &str, candidate: &[u8]) -> bool {
    let expected = saslprep_password(expected_plain);
    let got = saslprep_candidate_bytes(candidate);
    ct_eq(expected.as_bytes(), &got)
}

/// Build (scram verifier string, md5 inner hex) from a plaintext
/// password. Server-feature only (pbkdf2/sha2/hmac/md-5 crates); the
/// plaintext exists only for this call and is never stored.
#[cfg(feature = "server")]
pub fn make_verifiers(password: &str, username: &str) -> Result<(String, String)> {
    use digest::Digest as _;
    use digest::KeyInit as _;
    use hmac::{Hmac, Mac as _};
    let salt = crate::rng::fill_vec(16)
        .map_err(|e| Error::Repl(format!("cannot generate password salt: {e}")))?;
    let mut salted = vec![0u8; 32];
    let scram_password = saslprep_password(password);
    pbkdf2::pbkdf2_hmac::<sha2::Sha256>(
        scram_password.as_bytes(),
        &salt,
        ROLE_SCRAM_ITERATIONS as u32,
        &mut salted,
    );
    type H = Hmac<sha2::Sha256>;
    let mut client_key = H::new_from_slice(&salted).expect("hmac key any length");
    client_key.update(b"Client Key");
    let client_key = client_key.finalize().into_bytes();
    let stored = sha2::Sha256::digest(client_key).to_vec();
    let mut server_key = H::new_from_slice(&salted).expect("hmac key any length");
    server_key.update(b"Server Key");
    let server_key = server_key.finalize().into_bytes().to_vec();
    let verifier = format_verifier(&ScramParts {
        salt,
        iterations: ROLE_SCRAM_ITERATIONS,
        stored_key: stored,
        server_key,
    });
    let inner = <md5::Md5 as digest::Digest>::digest(format!("{password}{username}").as_bytes());
    Ok((verifier, hex_encode(&inner)))
}

#[cfg(not(feature = "server"))]
pub fn make_verifiers(_password: &str, _username: &str) -> Result<(String, String)> {
    Err(Error::Unsupported(
        "password verifiers require the `server` feature".into(),
    ))
}

/// Verify a presented cleartext password against a stored verifier
/// (recompute + constant-time compare of the stored key).
#[cfg(feature = "server")]
pub fn verify_cleartext(verifier: &str, candidate: &[u8]) -> bool {
    use digest::Digest as _;
    use digest::KeyInit as _;
    use hmac::{Hmac, Mac as _};
    let Some(parts) = parse_verifier(verifier) else {
        return false;
    };
    if parts.iterations == 0 || parts.iterations > 10_000_000 {
        return false;
    }
    let normalized = saslprep_candidate_bytes(candidate);
    let mut salted = vec![0u8; 32];
    pbkdf2::pbkdf2_hmac::<sha2::Sha256>(
        &normalized,
        &parts.salt,
        parts.iterations as u32,
        &mut salted,
    );
    type H = Hmac<sha2::Sha256>;
    let mut client_key = H::new_from_slice(&salted).expect("hmac key any length");
    client_key.update(b"Client Key");
    let client_key = client_key.finalize().into_bytes();
    let stored = sha2::Sha256::digest(client_key);
    ct_eq(&stored, &parts.stored_key)
}

#[cfg(not(feature = "server"))]
pub fn verify_cleartext(_verifier: &str, _candidate: &[u8]) -> bool {
    false
}

/// Expected MD5 wire response (`md5` + md5(md5_hex + salt)) from the
/// stored inner hash — lets MD5 login authenticate against the
/// verifier without plaintext.
#[cfg(feature = "server")]
pub fn md5_wire_response(md5_hex: &str, salt: &[u8]) -> String {
    let mut input = md5_hex.as_bytes().to_vec();
    input.extend_from_slice(salt);
    format!(
        "md5{}",
        hex_encode(&<md5::Md5 as digest::Digest>::digest(&input))
    )
}

#[cfg(not(feature = "server"))]
pub fn md5_wire_response(_md5_hex: &str, _salt: &[u8]) -> String {
    String::new()
}

// ---------------------------------------------------------------------------
// Per-session identity
// ---------------------------------------------------------------------------

/// Registered session identity (cached effective set keyed by catalog
/// version — the O(1)-per-statement check).
#[derive(Debug, Clone)]
pub struct SessionRole {
    pub session_user: String,
    pub current_user: String,
    pub cached_version: u64,
    pub effective: BTreeSet<String>,
    pub superuser: bool,
}

/// Snapshot installed thread-locally for one statement so expression
/// evaluation (`current_user`, `has_table_privilege`, …) can answer
/// without an engine reference.
#[derive(Debug, Clone)]
pub struct IdentitySnapshot {
    pub session_user: String,
    pub current_user: String,
    pub effective: BTreeSet<String>,
    pub superuser: bool,
    /// Shared snapshot (Arc): installing one per statement is O(1)
    /// instead of cloning every grant map (perf gate).
    pub catalog: Arc<RoleCatalog>,
    pub bootstrap_user: String,
    /// True when this identity came from a registered wire session
    /// (unregistered embedded callers keep bootstrap semantics).
    pub registered: bool,
}

thread_local! {
    static IDENTITY: std::cell::RefCell<Option<Arc<IdentitySnapshot>>> =
        const { std::cell::RefCell::new(None) };
}

/// Install `snap` for the current thread; returns the previous value
/// (restore by passing it back to [`clear_identity_snapshot`]).
pub fn enter_identity(snap: IdentitySnapshot) -> Option<Arc<IdentitySnapshot>> {
    IDENTITY.with(|c| c.borrow_mut().replace(Arc::new(snap)))
}

pub fn clear_identity_snapshot(prev: Option<Arc<IdentitySnapshot>>) {
    IDENTITY.with(|c| *c.borrow_mut() = prev);
}

pub fn identity_snapshot() -> Option<Arc<IdentitySnapshot>> {
    IDENTITY.with(|c| c.borrow().clone())
}

/// Default identity when no statement snapshot is installed (direct
/// expression evaluation in unit tests / embedded calls): the
/// historical single-user behaviour.
pub fn default_identity() -> IdentitySnapshot {
    IdentitySnapshot {
        session_user: "esuyo".to_string(),
        current_user: "esuyo".to_string(),
        effective: BTreeSet::from(["esuyo".to_string()]),
        superuser: true,
        catalog: Arc::new(RoleCatalog::default()),
        bootstrap_user: "esuyo".to_string(),
        registered: false,
    }
}

pub fn current_identity() -> Arc<IdentitySnapshot> {
    identity_snapshot().unwrap_or_else(|| Arc::new(default_identity()))
}

fn permission_denied(msg: impl Into<String>) -> Error {
    Error::PermissionDenied(msg.into())
}

/// Canonical overload-identity type name for the small type-name
/// grammar accepted by `GRANT ... ON FUNCTION f(types)` (matches
/// `udf::identity_type_name` spellings).
fn role_type_identity(raw: &str) -> Option<String> {
    let lower = raw.trim().to_ascii_lowercase();
    let norm = lower.rsplit('.').next().unwrap_or(&lower);
    let canon = match norm {
        "bool" | "boolean" => "boolean",
        "smallint" | "int2" | "smallserial" | "serial2" => "smallint",
        "int" | "integer" | "int4" | "serial" | "serial4" => "integer",
        "bigint" | "int8" | "int16" | "int32" | "int64" | "long" | "bigserial" | "serial8" => {
            "bigint"
        }
        "real" | "float4" => "real",
        "float" | "double" | "double precision" | "float8" | "float32" | "float64" => {
            "double precision"
        }
        "text" | "varchar" | "character varying" | "char" | "character" | "name" | "bpchar"
        | "symbol" | "string" => "text",
        "timestamp" | "timestamp without time zone" | "datetime" => "timestamp",
        "timestamptz" | "timestamp with time zone" => "timestamptz",
        "date" => "date",
        "time" | "time without time zone" => "time",
        "interval" => "interval",
        "json" => "json",
        "jsonb" => "jsonb",
        "uuid" | "guid" => "uuid",
        "numeric" | "decimal" | "dec" => "numeric",
        _ => return None,
    };
    Some(canon.to_string())
}

/// Create `path` and any missing parents with mode 0700 (on unix),
/// leaving pre-existing directories untouched.
fn create_dir_all_private(path: &std::path::Path) -> std::io::Result<()> {
    if path.is_dir() {
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            create_dir_all_private(parent)?;
        }
    }
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(e),
    }
}

pub(crate) fn must_be_owner(table: &str) -> Error {
    permission_denied(format!("must be owner of table {table}"))
}

pub(crate) fn denied_table(table: &str) -> Error {
    permission_denied(format!("permission denied for table {table}"))
}

// ---------------------------------------------------------------------------
// Tokenizer for role/grant statements (handled before the planner)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    /// Unquoted word, lowercased.
    Word(String),
    /// Quoted identifier, spelling preserved.
    Ident(String),
    /// String literal (unescaped content).
    Str(String),
    Sym(char),
}

fn lex(sql: &str) -> Vec<Tok> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b' ' | b'\t' | b'\n' | b'\r' => i += 1,
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(bytes.len());
            }
            b'\'' => {
                i += 1;
                let mut s = String::new();
                loop {
                    if i >= bytes.len() {
                        break;
                    }
                    if bytes[i] == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            s.push('\'');
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    // consume one UTF-8 char
                    let ch_len = utf8_len(bytes[i]);
                    let end = (i + ch_len).min(bytes.len());
                    s.push_str(&sql[i..end]);
                    i = end;
                }
                out.push(Tok::Str(s));
            }
            b'"' => {
                i += 1;
                let mut s = String::new();
                loop {
                    if i >= bytes.len() {
                        break;
                    }
                    if bytes[i] == b'"' {
                        if bytes.get(i + 1) == Some(&b'"') {
                            s.push('"');
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    let ch_len = utf8_len(bytes[i]);
                    let end = (i + ch_len).min(bytes.len());
                    s.push_str(&sql[i..end]);
                    i = end;
                }
                out.push(Tok::Ident(s));
            }
            b'$' if is_dollar_quote_start(bytes, i) => {
                // $$...$$ or $tag$...$tag$
                let tag_end = sql[i..].find('$').map(|p| i + p + 1).unwrap_or(i + 1);
                let tag = &sql[i..tag_end];
                if let Some(rest) = sql[tag_end..].find(tag) {
                    out.push(Tok::Str(sql[tag_end..tag_end + rest].to_string()));
                    i = tag_end + rest + tag.len();
                } else {
                    i = bytes.len();
                }
            }
            b'(' | b')' | b',' | b'.' | b';' | b'*' => {
                out.push(Tok::Sym(b as char));
                i += 1;
            }
            b'-' | b'+' => {
                // could start a number
                if bytes.get(i + 1).is_some_and(|c| c.is_ascii_digit()) {
                    let start = i;
                    i += 1;
                    while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                        i += 1;
                    }
                    out.push(Tok::Word(sql[start..i].to_string()));
                } else {
                    out.push(Tok::Sym(b as char));
                    i += 1;
                }
            }
            _ if b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80 => {
                let start = i;
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric()
                        || bytes[i] == b'_'
                        || bytes[i] == b'$'
                        || bytes[i] >= 0x80)
                {
                    i += 1;
                }
                out.push(Tok::Word(sql[start..i].to_ascii_lowercase()));
            }
            _ => {
                // skip other punctuation bytes one at a time
                i += 1;
            }
        }
    }
    out
}

fn utf8_len(b: u8) -> usize {
    if b < 0x80 {
        1
    } else if b >> 5 == 0b110 {
        2
    } else if b >> 4 == 0b1110 {
        3
    } else {
        4
    }
}

fn is_dollar_quote_start(bytes: &[u8], i: usize) -> bool {
    // $$ or $tag$ where tag is [A-Za-z_][A-Za-z0-9_]*
    let mut j = i + 1;
    if bytes.get(j) == Some(&b'$') {
        return true;
    }
    if !(bytes
        .get(j)
        .is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_'))
    {
        return false;
    }
    while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
        j += 1;
    }
    bytes.get(j) == Some(&b'$')
}

struct Cursor<'a> {
    toks: &'a [Tok],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(toks: &'a [Tok]) -> Self {
        Cursor { toks, pos: 0 }
    }
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.pos)
    }
    fn peek_word(&self) -> Option<&str> {
        match self.peek() {
            Some(Tok::Word(w)) => Some(w),
            _ => None,
        }
    }
    fn next(&mut self) -> Option<Tok> {
        let t = self.toks.get(self.pos).cloned();
        if t.is_some() {
            self.pos += 1;
        }
        t
    }
    fn eat_word(&mut self, w: &str) -> bool {
        if self.peek_word() == Some(w) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn eat_sym(&mut self, c: char) -> bool {
        if self.peek() == Some(&Tok::Sym(c)) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn at_end(&mut self) -> bool {
        // skip trailing semicolons
        while self.peek() == Some(&Tok::Sym(';')) {
            self.pos += 1;
        }
        self.pos >= self.toks.len()
    }
    /// One identifier: unquoted word (already lowercased) or quoted ident.
    fn ident(&mut self) -> Option<String> {
        match self.next()? {
            Tok::Word(w) => Some(w),
            Tok::Ident(s) => Some(s),
            _ => None,
        }
    }
    /// Object name `a.b.c` -> last component (+ qualifier ignored,
    /// single-schema engine). Also consumes a trailing `.*`.
    fn object_name(&mut self) -> Option<String> {
        let mut name = self.ident()?;
        loop {
            if self.eat_sym('.') {
                if self.eat_sym('*') {
                    break;
                }
                name = self.ident()?;
            } else {
                break;
            }
        }
        Some(name)
    }
    fn string(&mut self) -> Option<String> {
        match self.next()? {
            Tok::Str(s) => Some(s),
            _ => None,
        }
    }
}

/// Shared statement classifier for role/privilege/owner statements
/// handled by [`Engine::try_role_statement`] instead of the SQL
/// parser. Also used by the pgwire extended-protocol parse/describe
/// hooks so prepared role/grant DDL works (R4-4).
pub(crate) fn is_role_statement_sql(sql: &str) -> bool {
    let toks = lex(sql);
    let first = match toks.first() {
        Some(Tok::Word(w)) => w.as_str(),
        _ => return false,
    };
    let second = match toks.get(1) {
        Some(Tok::Word(w)) => w.as_str(),
        Some(Tok::Ident(_)) => "",
        _ => "",
    };
    if (first == "create" && (second == "role" || second == "user" || second == "sequence"))
        || (first == "alter" && (second == "role" || second == "user"))
        || (first == "drop" && (second == "role" || second == "user" || second == "sequence"))
        || first == "grant"
        || first == "revoke"
        || (first == "set" && (second == "role" || second == "session"))
        || (first == "reset" && second == "role")
        || (first == "alter" && second == "default")
    {
        return true;
    }
    // ALTER TABLE [IF EXISTS] <table> OWNER TO <role>
    if first == "alter" && second == "table" {
        let mut cur = Cursor::new(&toks);
        cur.eat_word("alter");
        cur.eat_word("table");
        if cur.eat_word("if") {
            let _ = cur.eat_word("exists");
        }
        if cur.object_name().is_some() && cur.eat_word("owner") {
            return true;
        }
    }
    false
}

fn valid_role_name(name: &str) -> bool {
    !name.is_empty()
        && name != PUBLIC_GRANTEE
        && name != LEGACY_PUBLIC_GRANTEE
        && name.len() <= 63
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$' || c == '-')
        && !name.chars().next().is_some_and(|c| c.is_ascii_digit())
        && !name.contains('\t')
        && !name.contains('\n')
}

/// Best-effort referenced-table extraction from raw SQL text
/// (identifiers after FROM/JOIN keywords). Used for CREATE VIEW
/// checks and the pg streaming fast-path gate, where a full parse is
/// not available. `INTO`/`UPDATE` targets are handled by callers.
pub fn extract_from_tables(sql: &str) -> Vec<String> {
    let toks = lex(sql);
    let mut out = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        if matches!(&toks[i], Tok::Word(w) if w == "from" || w == "join") {
            // next identifier (possibly schema-qualified)
            let mut j = i + 1;
            let mut name: Option<String> = None;
            while j < toks.len() {
                match &toks[j] {
                    Tok::Word(w) => {
                        name = Some(w.clone());
                        j += 1;
                    }
                    Tok::Ident(s) => {
                        name = Some(s.clone());
                        j += 1;
                    }
                    Tok::Sym('.') => {
                        j += 1;
                        continue;
                    }
                    _ => break,
                }
                if j < toks.len() && toks[j] == Tok::Sym('.') {
                    continue;
                }
                break;
            }
            if let Some(n) = name {
                if !out.contains(&n) {
                    out.push(n);
                }
            }
        }
        i += 1;
    }
    out
}

// ---------------------------------------------------------------------------
// Engine integration
// ---------------------------------------------------------------------------

impl crate::Engine {
    /// The configured bootstrap (single `--user`) name, if set.
    pub fn bootstrap_user(&self) -> String {
        self.bootstrap_user_name()
    }

    pub(crate) fn bootstrap_user_name(&self) -> String {
        self.bootstrap_user
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .unwrap_or_else(|| "esuyo".to_string())
    }

    /// Set the bootstrap superuser name (the existing single
    /// `--user`/`--password-file` identity). Idempotent; called by
    /// the wire server at startup. The bootstrap role is a virtual
    /// superuser: it exists even with an empty catalog, and a real
    /// catalog row (created later) shadows the virtual one.
    pub fn set_bootstrap_user(&self, name: &str) {
        *self
            .bootstrap_user
            .write()
            .unwrap_or_else(|p| p.into_inner()) = Some(name.to_string());
    }

    /// Snapshot of the role catalog (cloned; catalogs are small).
    pub fn roles_snapshot(&self) -> RoleCatalog {
        (**self.roles.read().unwrap_or_else(|p| p.into_inner())).clone()
    }

    /// Shared snapshot of the role catalog (O(1); the per-statement
    /// identity path). Mutations install a fresh Arc, so snapshots
    /// are immutable.
    pub fn roles_snapshot_arc(&self) -> Arc<RoleCatalog> {
        self.roles.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// Current role-catalog mutation counter (cheap long-lived-stream
    /// revalidation gate: a change means GRANT/REVOKE/role DDL ran).
    pub fn role_catalog_version(&self) -> u64 {
        self.roles_snapshot_arc().version
    }

    pub fn has_roles(&self) -> bool {
        !self.roles_snapshot().roles.is_empty()
    }

    /// The effective role definition for `name`: catalog row, else the
    /// virtual bootstrap superuser, else `None`.
    pub fn role_def(&self, name: &str) -> Option<RoleDef> {
        let cat = self.roles_snapshot();
        self.role_def_in(&cat, name)
    }

    pub(crate) fn role_def_in(&self, cat: &RoleCatalog, name: &str) -> Option<RoleDef> {
        if let Some(r) = cat.roles.get(name) {
            return Some(r.clone());
        }
        if name == self.bootstrap_user_name() {
            let mut r = RoleDef::new(10, name);
            r.login = true;
            r.superuser = true;
            return Some(r);
        }
        None
    }

    /// All roles visible in catalog views: catalog rows plus the
    /// virtual bootstrap row (oid 10) when it has no catalog row.
    pub fn all_role_defs(&self) -> Vec<RoleDef> {
        let cat = self.roles_snapshot();
        self.all_role_defs_in(&cat)
    }

    pub(crate) fn all_role_defs_in(&self, cat: &RoleCatalog) -> Vec<RoleDef> {
        let mut out: Vec<RoleDef> = cat.roles.values().cloned().collect();
        let bootstrap = self.bootstrap_user_name();
        if !cat.roles.contains_key(&bootstrap) {
            let mut r = RoleDef::new(10, &bootstrap);
            r.login = true;
            r.superuser = true;
            out.push(r);
        }
        out.sort_by_key(|r| r.oid);
        out
    }

    fn roles_dir_file(&self) -> Option<std::path::PathBuf> {
        self.backend().root().map(|r| r.join(".roles"))
    }

    /// Load `<root>/.roles` into memory (called at open and after a
    /// snapshot swap; a missing file means the empty catalog).
    pub(crate) fn load_roles(&self) {
        let snap = match self.roles_dir_file() {
            Some(path) => match std::fs::read_to_string(&path) {
                Ok(text) => RoleCatalog::parse(&text),
                Err(_) => {
                    // Missing file is the normal pre-roles case.
                    RoleCatalog::parse("ESUYO-ROLES-V1\nNEXT\t11\nVERSION\t0\n")
                }
            },
            None => None,
        };
        let cat = snap.unwrap_or_else(|| {
            eprintln!(
                "warning: ignoring malformed .roles file; starting with an empty role catalog"
            );
            RoleCatalog::default()
        });
        *self.roles.write().unwrap_or_else(|p| p.into_inner()) = Arc::new(cat);
    }

    /// Persist `cat` to `<root>/.roles` (atomic temp-file + rename +
    /// fsync, like `.views/`). In-memory engines keep it in RAM only.
    pub(crate) fn persist_roles(&self, cat: &RoleCatalog) -> Result<()> {
        if let Some(path) = self.roles_dir_file() {
            if let Some(parent) = path.parent() {
                create_dir_all_private(parent)?;
            }
            let mut tmp_os = path.as_os_str().to_owned();
            tmp_os.push(".tmp");
            let tmp = std::path::PathBuf::from(tmp_os);
            {
                use std::io::Write as _;
                let mut opts = std::fs::OpenOptions::new();
                opts.create(true).write(true).truncate(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    // N5: the catalog holds password verifier material
                    // (SCRAM + MD5 inner hash); never create it
                    // group/world readable regardless of umask.
                    opts.mode(0o600);
                }
                let mut f = opts.open(&tmp)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    // Tighten a pre-existing tmp left by an older build.
                    f.set_permissions(std::fs::Permissions::from_mode(0o600))?;
                }
                f.write_all(cat.serialize().as_bytes())?;
                f.sync_all()?;
            }
            std::fs::rename(&tmp, &path)?;
            if let Some(parent) = path.parent() {
                crate::partition::sync_dir_best_effort(parent);
            }
        }
        Ok(())
    }

    /// Install `cat` as the live catalog (memory + disk) and repair
    /// session state: sessions whose user was dropped (or whose
    /// current role was dropped) are terminated / reset.
    pub(crate) fn install_role_catalog(&self, cat: RoleCatalog) -> Result<()> {
        self.persist_roles(&cat)?;
        let dropped: Vec<String> = {
            let mut guard = self.roles.write().unwrap_or_else(|p| p.into_inner());
            let old = std::mem::replace(&mut *guard, Arc::new(cat.clone()));
            let mut d = Vec::new();
            for name in old.roles.keys() {
                if !cat.roles.contains_key(name) {
                    d.push(name.clone());
                }
            }
            d
        };
        if !dropped.is_empty() {
            let bootstrap = self.bootstrap_user_name();
            let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
            let mut terminated = self
                .terminated_role_sessions
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let sids: Vec<u64> = sessions.keys().copied().collect();
            for sid in sids {
                let kill = match sessions.get(&sid) {
                    Some(s) => dropped.contains(&s.session_user) && s.session_user != bootstrap,
                    None => false,
                };
                if kill {
                    sessions.remove(&sid);
                    terminated.insert(sid);
                } else if let Some(s) = sessions.get_mut(&sid) {
                    if dropped.contains(&s.current_user) {
                        s.current_user = s.session_user.clone();
                    }
                    s.cached_version = u64::MAX; // force recompute
                }
            }
        } else {
            // Version bump invalidates cached effective sets lazily.
            let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
            for s in sessions.values_mut() {
                s.cached_version = u64::MAX;
            }
        }
        Ok(())
    }

    /// Apply a replicated catalog snapshot (WAL kind 33 apply).
    pub(crate) fn apply_role_catalog_text(&self, text: &str) -> Result<()> {
        let cat = RoleCatalog::parse(text)
            .ok_or_else(|| Error::CorruptLog("malformed RoleCatalog record".into()))?;
        self.install_role_catalog(cat)
    }

    /// Owner of a table/view/function object key, defaulting to the
    /// bootstrap user for objects created before roles existed.
    pub fn object_owner(&self, key: &str) -> String {
        let cat = self.roles_snapshot();
        cat.owners
            .get(key)
            .cloned()
            .unwrap_or_else(|| self.bootstrap_user_name())
    }

    /// RoleCatalog record piggybacked on a CREATE batch so replicas
    /// learn the new object's owner (and default privileges) in the
    /// same atomic batch. `None` when the catalog is still empty
    /// (pre-roles databases stay byte-identical in the log).
    pub(crate) fn object_created_record(&self, key: &str) -> Option<crate::repl::RecordKind> {
        let mut cat = self.roles_snapshot();
        if cat.roles.is_empty() {
            return None;
        }
        let owner = self.session_identity_for(None).current_user;
        cat.owners.insert(key.to_string(), owner.clone());
        // ALTER DEFAULT PRIVILEGES for tables (not views/functions).
        if !key.starts_with("func:") && !self.view_exists(key) {
            self.apply_default_privs(&mut cat, &owner, key);
        }
        cat.version = cat.version.wrapping_add(1);
        Some(crate::repl::RecordKind::RoleCatalog {
            text: cat.serialize(),
        })
    }

    /// Standalone (non-replicated) counterpart of
    /// [`Self::object_created_record`]: mutate + persist locally.
    pub(crate) fn note_object_created(&self, key: &str) {
        let _roles_guard = self.roles_write_lock.lock();
        let mut cat = self.roles_snapshot();
        if cat.roles.is_empty() {
            return;
        }
        let owner = self.session_identity_for(None).current_user;
        cat.owners.insert(key.to_string(), owner.clone());
        if !key.starts_with("func:") && !self.view_exists(key) {
            self.apply_default_privs(&mut cat, &owner, key);
        }
        cat.version = cat.version.wrapping_add(1);
        let _ = self.install_role_catalog(cat);
    }

    fn apply_default_privs(&self, cat: &mut RoleCatalog, creator: &str, table: &str) {
        let additions: Vec<(String, u8)> = cat
            .default_privs
            .iter()
            .filter(|((c, _), _)| c == creator)
            .map(|((_, g), bits)| (g.clone(), *bits))
            .collect();
        for (grantee, bits) in additions {
            if grantee == creator {
                continue;
            }
            let entry = cat
                .table_grants
                .entry((table.to_string(), grantee.clone()))
                .or_insert((0, false));
            entry.0 |= bits;
            let rec = cat
                .table_grant_grantors
                .entry((table.to_string(), grantee, creator.to_string()))
                .or_insert((0, false));
            rec.0 |= bits;
        }
    }

    /// Local deterministic cleanup when a DROP TABLE/VIEW/FUNCTION
    /// record applies (every node derives the same catalog).
    pub(crate) fn catalog_object_dropped(&self, key: &str) {
        let _roles_guard = self.roles_write_lock.lock();
        self.catalog_object_dropped_applied(key);
    }

    /// Apply-path variant of [`Self::catalog_object_dropped`]: the
    /// caller is already inside the ordered WAL/raft apply path and
    /// must not re-acquire `roles_write_lock` (the committer may hold
    /// it across proposal, and apply runs synchronously there).
    pub(crate) fn catalog_object_dropped_applied(&self, key: &str) {
        let mut cat = self.roles_snapshot();
        if cat.roles.is_empty() && cat.owners.is_empty() {
            return;
        }
        let mut changed = cat.owners.remove(key).is_some();
        if let Some(func_name) = key.strip_prefix("func:") {
            // Drop every per-overload EXECUTE ACL for this name.
            let prefix = format!("func:{func_name}(");
            let before = cat.function_grants.len();
            cat.function_grants.retain(|(k, _), _| {
                let keep = !k.starts_with(&prefix);
                changed |= !keep;
                keep
            });
            let before_managed = cat.function_acl_managed.len();
            cat.function_acl_managed.retain(|k| {
                let keep = !k.starts_with(&prefix);
                changed |= !keep;
                keep
            });
            changed |= cat.function_grants.len() != before
                || cat.function_acl_managed.len() != before_managed;
        }
        cat.table_grants.retain(|(t, _), _| {
            let keep = t != key;
            changed |= !keep;
            keep
        });
        cat.column_grants.retain(|(t, _, _), _| {
            let keep = t != key;
            changed |= !keep;
            keep
        });
        cat.table_grant_grantors.retain(|(t, _, _), _| {
            let keep = t != key;
            changed |= !keep;
            keep
        });
        cat.column_grant_grantors.retain(|(t, _, _, _), _| {
            let keep = t != key;
            changed |= !keep;
            keep
        });
        if changed {
            cat.version = cat.version.wrapping_add(1);
            let _ = self.install_role_catalog(cat);
        }
    }

    /// Local deterministic rename of owner/grant keys (RENAME TABLE
    /// apply on every node).
    pub(crate) fn catalog_object_renamed(&self, old: &str, new: &str) {
        let _roles_guard = self.roles_write_lock.lock();
        self.catalog_object_renamed_applied(old, new);
    }

    /// Apply-path variant of [`Self::catalog_object_renamed`] (see
    /// [`Self::catalog_object_dropped_applied`]).
    pub(crate) fn catalog_object_renamed_applied(&self, old: &str, new: &str) {
        let mut cat = self.roles_snapshot();
        if cat.roles.is_empty() && cat.owners.is_empty() {
            return;
        }
        let mut changed = false;
        if let Some(owner) = cat.owners.remove(old) {
            cat.owners.insert(new.to_string(), owner);
            changed = true;
        }
        let grants: Vec<((String, String), (u8, bool))> = cat
            .table_grants
            .iter()
            .filter(|((t, _), _)| t == old)
            .map(|((_, g), v)| ((g.clone(), String::new()), *v))
            .collect();
        for ((grantee, _), v) in grants {
            cat.table_grants.remove(&(old.to_string(), grantee.clone()));
            cat.table_grants.insert((new.to_string(), grantee), v);
            changed = true;
        }
        let cgrants: Vec<((String, String), (u8, bool))> = cat
            .column_grants
            .iter()
            .filter(|((t, _, _), _)| t == old)
            .map(|((_, c, g), v)| ((c.clone(), g.clone()), *v))
            .collect();
        for ((col, grantee), v) in cgrants {
            cat.column_grants
                .remove(&(old.to_string(), col.clone(), grantee.clone()));
            cat.column_grants.insert((new.to_string(), col, grantee), v);
            changed = true;
        }
        let tkeys: Vec<GrantorRec3> = cat
            .table_grant_grantors
            .iter()
            .filter(|((t, _, _), _)| t == old)
            .map(|((_, g, gr), v)| ((g.clone(), gr.clone(), String::new()), *v))
            .collect();
        for ((grantee, grantor, _), v) in tkeys {
            cat.table_grant_grantors
                .remove(&(old.to_string(), grantee.clone(), grantor.clone()));
            cat.table_grant_grantors
                .insert((new.to_string(), grantee, grantor), v);
            changed = true;
        }
        let ckeys2: Vec<GrantorRec3> = cat
            .column_grant_grantors
            .iter()
            .filter(|((t, _, _, _), _)| t == old)
            .map(|((_, c, g, gr), v)| ((c.clone(), g.clone(), gr.clone()), *v))
            .collect();
        for ((col, grantee, grantor), v) in ckeys2 {
            cat.column_grant_grantors.remove(&(
                old.to_string(),
                col.clone(),
                grantee.clone(),
                grantor.clone(),
            ));
            cat.column_grant_grantors
                .insert((new.to_string(), col, grantee, grantor), v);
            changed = true;
        }
        if changed {
            cat.version = cat.version.wrapping_add(1);
            let _ = self.install_role_catalog(cat);
        }
    }

    // -- sessions ---------------------------------------------------

    /// Register (or re-register) the wire identity for a session id.
    pub fn register_role_session(&self, sid: u64, user: &str) {
        let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
        sessions.insert(
            sid,
            SessionRole {
                session_user: user.to_string(),
                current_user: user.to_string(),
                cached_version: u64::MAX,
                effective: BTreeSet::new(),
                superuser: false,
            },
        );
        self.terminated_role_sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&sid);
    }

    /// Forget a session identity (connection teardown).
    pub fn clear_role_session(&self, sid: u64) {
        self.role_sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&sid);
        self.terminated_role_sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&sid);
    }

    pub fn role_session_user(&self, sid: u64) -> Option<String> {
        self.role_sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&sid)
            .map(|s| s.session_user.clone())
    }

    /// Number of live registered sessions for `user` (connection-limit
    /// accounting).
    pub fn role_connection_count(&self, user: &str) -> usize {
        self.role_sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .filter(|s| s.session_user == user)
            .count()
    }

    /// Session identity for the current statement: the registered
    /// session for the thread's session id, else the bootstrap
    /// superuser (embedded callers / pre-roles back-compat).
    pub(crate) fn session_identity_for(&self, _unused: Option<u64>) -> IdentitySnapshot {
        let sid = crate::sql::sequences::current_session_id();
        self.identity_for_session(sid)
    }

    pub(crate) fn identity_for_session(&self, sid: u64) -> IdentitySnapshot {
        let cat = self.roles_snapshot_arc();
        let bootstrap = self.bootstrap_user_name();
        let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
        match sessions.get_mut(&sid) {
            Some(s) => {
                if s.cached_version != cat.version {
                    let (effective, superuser) =
                        if cat.roles.contains_key(&s.current_user) || s.current_user == bootstrap {
                            let (mut eff, sup) = cat.effective_set(&s.current_user);
                            if s.current_user == bootstrap && !cat.roles.contains_key(&bootstrap) {
                                eff.insert(bootstrap.clone());
                                (eff, true)
                            } else {
                                (eff, sup)
                            }
                        } else {
                            (BTreeSet::from([s.current_user.clone()]), false)
                        };
                    s.effective = effective;
                    s.superuser = superuser;
                    s.cached_version = cat.version;
                }
                IdentitySnapshot {
                    session_user: s.session_user.clone(),
                    current_user: s.current_user.clone(),
                    effective: s.effective.clone(),
                    superuser: s.superuser,
                    catalog: cat,
                    bootstrap_user: bootstrap,
                    registered: true,
                }
            }
            None => IdentitySnapshot {
                session_user: bootstrap.clone(),
                current_user: bootstrap,
                effective: BTreeSet::new(),
                superuser: true,
                catalog: cat,
                bootstrap_user: self.bootstrap_user_name(),
                registered: false,
            },
        }
    }

    /// Whether wire-session enforcement applies: roles exist (or the
    /// session is explicitly registered) and the caller is not on the
    /// unregistered embedded path.
    pub(crate) fn enforcement_active(&self, ident: &IdentitySnapshot) -> bool {
        // Enforcement bites only for registered wire sessions once
        // roles exist. Unregistered embedded callers keep
        // bootstrap-superuser semantics (back-compat), and an empty
        // catalog is exactly the pre-feature behaviour.
        ident.registered && !ident.catalog.roles.is_empty()
    }

    fn check_not_terminated(&self) -> Result<()> {
        let sid = crate::sql::sequences::current_session_id();
        if sid != 0
            && self
                .terminated_role_sessions
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(&sid)
        {
            return Err(permission_denied(
                "terminating connection due to administrator command (role dropped)",
            ));
        }
        Ok(())
    }

    /// Build the thread-local identity snapshot for one statement
    /// (also refuses terminated sessions). Call at statement entry.
    pub(crate) fn begin_statement_identity(&self) -> Result<Option<Arc<IdentitySnapshot>>> {
        self.check_not_terminated()?;
        let ident = self.session_identity_for(None);
        Ok(enter_identity(ident))
    }

    // -- authorization helpers ---------------------------------------

    /// Core privilege test against a snapshot.
    pub fn snapshot_has_table_priv(
        snap: &IdentitySnapshot,
        table: &str,
        priv_bit: u8,
        columns: Option<&[String]>,
    ) -> bool {
        if snap.superuser {
            return true;
        }
        let owner = snap
            .catalog
            .owners
            .get(table)
            .cloned()
            .unwrap_or_else(|| snap.bootstrap_user.clone());
        if snap.effective.contains(&owner) {
            return true;
        }
        for g in snap
            .effective
            .iter()
            .chain(std::iter::once(&PUBLIC_GRANTEE.to_string()))
        {
            if let Some((bits, _)) = snap
                .catalog
                .table_grants
                .get(&(table.to_string(), g.clone()))
            {
                if bits & priv_bit != 0 {
                    return true;
                }
            }
        }
        if let Some(cols) = columns {
            if (priv_bit == PRIV_SELECT || priv_bit == PRIV_UPDATE || priv_bit == PRIV_INSERT)
                && !cols.is_empty()
                && cols.iter().all(|c| {
                    snap.effective.iter().any(|g| {
                        snap.catalog
                            .column_grants
                            .get(&(table.to_string(), c.clone(), g.clone()))
                            .is_some_and(|(bits, _)| bits & priv_bit != 0)
                    }) || snap.effective.iter().any(|_g| {
                        snap.catalog
                            .column_grants
                            .get(&(table.to_string(), c.clone(), PUBLIC_GRANTEE.to_string()))
                            .is_some_and(|(bits, _)| bits & priv_bit != 0)
                    })
                })
            {
                return true;
            }
        }
        false
    }

    /// N7: function EXECUTE privilege check for a resolved overload.
    /// Unmanaged functions keep the PostgreSQL default PUBLIC EXECUTE;
    /// once GRANT/REVOKE ON FUNCTION has touched the overload, only
    /// explicit grantees (plus owner/superuser) pass.
    pub(crate) fn check_function_execute(
        &self,
        ident: &IdentitySnapshot,
        name: &str,
        signature_types: &str,
    ) -> Result<()> {
        if !self.enforcement_active(ident) || ident.superuser {
            return Ok(());
        }
        let acl_key = format!("func:{name}({signature_types})");
        let owner = ident
            .catalog
            .owners
            .get(&format!("func:{name}"))
            .cloned()
            .unwrap_or_else(|| ident.bootstrap_user.clone());
        if ident.effective.contains(&owner) {
            return Ok(());
        }
        let allowed = if !ident.catalog.function_acl_managed.contains(&acl_key) {
            true
        } else {
            ident.effective.iter().any(|g| {
                ident
                    .catalog
                    .function_grants
                    .contains_key(&(acl_key.clone(), g.clone()))
            }) || ident
                .catalog
                .function_grants
                .contains_key(&(acl_key.clone(), PUBLIC_GRANTEE.to_string()))
        };
        if allowed {
            Ok(())
        } else {
            Err(permission_denied(format!(
                "permission denied for function {name}"
            )))
        }
    }

    pub(crate) fn require_table_priv(
        &self,
        ident: &IdentitySnapshot,
        table: &str,
        priv_bit: u8,
        columns: Option<&[String]>,
    ) -> Result<()> {
        if !self.enforcement_active(ident) {
            return Ok(());
        }
        if Self::snapshot_has_table_priv(ident, table, priv_bit, columns) {
            Ok(())
        } else {
            Err(denied_table(table))
        }
    }

    pub(crate) fn require_owner(
        &self,
        ident: &IdentitySnapshot,
        key: &str,
        display_table: &str,
    ) -> Result<()> {
        if !self.enforcement_active(ident) || ident.superuser {
            return Ok(());
        }
        let owner = ident
            .catalog
            .owners
            .get(key)
            .cloned()
            .unwrap_or_else(|| ident.bootstrap_user.clone());
        if ident.effective.contains(&owner) {
            Ok(())
        } else {
            Err(must_be_owner(display_table))
        }
    }

    pub(crate) fn require_superuser(&self, ident: &IdentitySnapshot, what: &str) -> Result<()> {
        if !self.enforcement_active(ident) || ident.superuser {
            return Ok(());
        }
        Err(permission_denied(format!("must be superuser to {what}")))
    }

    /// COPY privilege probe for the pg frontend (COPY statements are
    /// executed outside the planner there in places): FROM needs
    /// INSERT, TO needs SELECT. With an explicit column list the
    /// privilege may be column-level (PostgreSQL COPY semantics);
    /// without one it must be table-level (all columns are read /
    /// written).
    pub fn check_copy_privilege(
        &self,
        sid: u64,
        table: &str,
        columns: Option<&[String]>,
        from: bool,
    ) -> Result<()> {
        let ident = self.identity_for_session(sid);
        if !self.enforcement_active(&ident) {
            return Ok(());
        }
        let bit = if from { PRIV_INSERT } else { PRIV_SELECT };
        self.require_table_priv(&ident, table, bit, columns)
    }

    /// Sequence privilege gate for `nextval`/`currval`/`setval` on a
    /// standalone sequence (PostgreSQL: USAGE allows nextval/currval,
    /// SELECT allows currval, UPDATE allows nextval/setval; the
    /// owner and superusers always pass). Serial-column sequences
    /// are not gated here (existing behaviour: the INSERT privilege
    /// that drives the default is the gate).
    pub(crate) fn check_sequence_privilege(
        &self,
        ident: &IdentitySnapshot,
        seq: &str,
        kind: &str,
    ) -> Result<()> {
        if !self.enforcement_active(ident) || ident.superuser {
            return Ok(());
        }
        let owner = ident
            .catalog
            .owners
            .get(seq)
            .cloned()
            .unwrap_or_else(|| ident.bootstrap_user.clone());
        if ident.effective.contains(&owner) {
            return Ok(());
        }
        let need: u8 = match kind {
            "nextval" => SEQ_PRIV_USAGE | SEQ_PRIV_UPDATE,
            "currval" => SEQ_PRIV_USAGE | SEQ_PRIV_SELECT,
            "setval" => SEQ_PRIV_UPDATE,
            _ => SEQ_PRIV_USAGE,
        };
        let ok = ident.effective.iter().any(|g| {
            ident
                .catalog
                .sequence_grants
                .get(&(seq.to_string(), g.clone()))
                .is_some_and(|(bits, _)| bits & need != 0)
        }) || ident
            .catalog
            .sequence_grants
            .get(&(seq.to_string(), PUBLIC_GRANTEE.to_string()))
            .is_some_and(|(bits, _)| bits & need != 0);
        if ok {
            Ok(())
        } else {
            Err(permission_denied(format!(
                "permission denied for sequence {seq}"
            )))
        }
    }

    /// Whether session `sid` may SELECT every table in `tables`
    /// (streaming fast-path gate in the pg frontend: when false the
    /// caller falls through to the engine path, which reports the
    /// proper error).
    pub fn session_may_select(&self, sid: u64, tables: &[String]) -> bool {
        let ident = self.identity_for_session(sid);
        if !self.enforcement_active(&ident) {
            return true;
        }
        tables
            .iter()
            .all(|t| Self::snapshot_has_table_priv(&ident, t, PRIV_SELECT, None))
    }

    // -- authentication support (pg frontend + gateway) ---------------

    /// Login gate: role exists (or is the bootstrap virtual), can
    /// LOGIN, and is not past VALID UNTIL. Unknown/expired/NOLOGIN
    /// all collapse to `false` so every failure path looks identical.
    pub fn role_can_login(&self, user: &str) -> bool {
        let Some(def) = self.role_def(user) else {
            return false;
        };
        if !def.login {
            return false;
        }
        if let Some(until) = def.valid_until_ns {
            if crate::sql::value::now_ns() > until {
                return false;
            }
        }
        true
    }

    /// SCRAM secret parts for pgwire's verifier-based SCRAM
    /// (`ScramSecret::Verifier`). `None` for unknown/passwordless
    /// roles — callers substitute an equivalent dummy verifier so
    /// unknown roles take the same code path.
    pub fn role_scram_parts(&self, user: &str) -> Option<ScramParts> {
        let def = self.role_def(user)?;
        let verifier = def.verifier.as_ref()?;
        parse_verifier(verifier)
    }

    /// Constant dummy verifier material for unknown roles (same
    /// SCRAM failure path, no existence leak).
    pub fn dummy_scram_parts() -> ScramParts {
        ScramParts {
            salt: vec![7u8; 16],
            iterations: ROLE_SCRAM_ITERATIONS,
            stored_key: vec![3u8; 32],
            server_key: vec![5u8; 32],
        }
    }

    /// MD5 inner hex for `user` (None = passwordless/unknown).
    pub fn role_md5_hex(&self, user: &str) -> Option<String> {
        self.role_def(user)?.md5_hex
    }

    /// Cleartext verification against the stored verifier (constant
    /// time). The bootstrap virtual role has no verifier: pgwire
    /// falls back to the configured password in that case.
    pub fn verify_role_cleartext(&self, user: &str, candidate: &[u8]) -> bool {
        let Some(def) = self.role_def(user) else {
            return false;
        };
        let Some(verifier) = def.verifier.as_deref() else {
            return false;
        };
        verify_cleartext(verifier, candidate)
    }

    /// Whether a connection limit applies and is already reached.
    pub fn role_connection_limit_reached(&self, user: &str) -> bool {
        let Some(def) = self.role_def(user) else {
            return false;
        };
        def.connlimit >= 0 && (self.role_connection_count(user) as i64) >= def.connlimit
    }

    /// Internal gateway channel:
    /// `login|super|verifier|md5hex|connlimit|has_write` for `user`,
    /// only for superuser callers (checked by the caller). `has_write`
    /// is 1 when the role (via memberships/PUBLIC) holds any write
    /// privilege anywhere or owns any object — the gateway uses it to
    /// refuse writes locally for read-only roles.
    pub fn role_auth_info_string(&self, user: &str) -> Option<String> {
        let def = self.role_def(user)?;
        let cat = self.roles_snapshot();
        let (eff, sup) = cat.effective_set(user);
        let write_bits = PRIV_INSERT | PRIV_UPDATE | PRIV_DELETE | PRIV_TRUNCATE;
        let mut has_write = sup || def.superuser;
        if !has_write {
            let member_or_public = |g: &str| eff.contains(g) || g == PUBLIC_GRANTEE;
            has_write = cat.owners.values().any(|o| eff.contains(o))
                || cat
                    .table_grants
                    .iter()
                    .any(|((_, g), (bits, _))| member_or_public(g) && bits & write_bits != 0)
                || cat.column_grants.iter().any(|((_, _, g), (bits, _))| {
                    member_or_public(g) && bits & (PRIV_INSERT | PRIV_UPDATE) != 0
                })
                || cat
                    .default_privs
                    .iter()
                    .any(|((_, g), bits)| eff.contains(g) && bits & write_bits != 0);
        }
        Some(format!(
            "{}|{}|{}|{}|{}|{}",
            def.login as u8,
            def.superuser as u8,
            def.verifier.as_deref().unwrap_or_default(),
            def.md5_hex.as_deref().unwrap_or_default(),
            def.connlimit,
            has_write as u8
        ))
    }

    /// Whether session `sid` is a superuser (gateway internal query
    /// gate / pg `is_superuser` parameter).
    pub fn session_is_superuser(&self, sid: u64) -> bool {
        self.identity_for_session(sid).superuser
    }

    /// Effective (session_user, current_user) for a session.
    pub fn session_users(&self, sid: u64) -> (String, String) {
        let ident = self.identity_for_session(sid);
        (ident.session_user, ident.current_user)
    }
}

// ---------------------------------------------------------------------------
// Role/grant statements (intercepted before the planner)
// ---------------------------------------------------------------------------

fn command(tag: &str) -> Result<QueryResult> {
    Ok(QueryResult::Command {
        tag: tag.to_string(),
        rows_affected: 0,
    })
}

fn parse_error(msg: impl Into<String>) -> Error {
    Error::Parse(msg.into())
}

#[derive(Default)]
struct RoleOptions {
    login: Option<bool>,
    superuser: Option<bool>,
    inherit: Option<bool>,
    createrole: Option<bool>,
    createdb: Option<bool>,
    connlimit: Option<i64>,
    valid_until_ns: Option<Option<i64>>,
    password: Option<Option<String>>,
    in_role: Vec<String>,
}

fn parse_timestamp_literal(s: &str) -> Result<Option<i64>> {
    let t = s.trim();
    if t.eq_ignore_ascii_case("infinity") {
        return Ok(None);
    }
    if t.eq_ignore_ascii_case("-infinity") {
        return Ok(Some(i64::MIN / 4));
    }
    crate::sql::value::parse_timestamp_ns(t)
        .map(Some)
        .map_err(|e| parse_error(format!("invalid timestamp: {e}")))
}

impl crate::Engine {
    fn mutate_catalog<'a, F>(
        &'a self,
        f: F,
    ) -> Result<(RoleCatalog, parking_lot::MutexGuard<'a, ()>)>
    where
        F: FnOnce(&mut RoleCatalog, &Self) -> Result<()>,
    {
        // Serialize the whole snapshot -> mutate -> commit sequence.
        // The returned guard must be kept alive by the caller until
        // the catalog is installed (commit_role_catalog), otherwise
        // two concurrent role DDL statements can lose an update.
        let guard = self.roles_write_lock.lock();
        let engine = self;
        let mut cat = self.roles_snapshot();
        // Give mutations based on the virtual bootstrap row a real row
        // to edit only when the statement targets it explicitly - the
        // closure handles that via `ensure_real_role`.
        f(&mut cat, engine)?;
        cat.next_oid = cat
            .next_oid
            .max(cat.roles.values().map(|r| r.oid + 1).max().unwrap_or(11));
        cat.version = cat.version.wrapping_add(1);
        Ok((cat, guard))
    }

    fn ensure_real_role(&self, cat: &mut RoleCatalog, name: &str) -> Result<RoleDef> {
        if let Some(r) = cat.roles.get(name) {
            return Ok(r.clone());
        }
        if name == self.bootstrap_user_name() {
            let mut r = RoleDef::new(10, name);
            r.login = true;
            r.superuser = true;
            cat.roles.insert(name.to_string(), r.clone());
            return Ok(r);
        }
        Err(Error::UndefinedRole(name.to_string()))
    }

    pub(crate) fn can_admin_role(&self, ident: &IdentitySnapshot, target: &str) -> bool {
        if !self.enforcement_active(ident) || ident.superuser {
            return true;
        }
        if let Some(def) = ident.catalog.roles.get(&ident.current_user) {
            if def.createrole {
                // CREATEROLE may administer non-superuser roles.
                return ident.catalog.roles.get(target).is_none_or(|t| !t.superuser);
            }
        }
        false
    }

    /// Intercept role/grant/session-authorization statements.
    /// Returns `Some` when the statement was handled (or refused).
    #[allow(dead_code)]
    pub(crate) fn try_role_statement(
        &self,
        sql: &str,
        cancel: Option<&crate::sql::cancel::CancelToken>,
    ) -> Option<Result<QueryResult>> {
        let toks = lex(sql);
        let first = match toks.first() {
            Some(Tok::Word(w)) => w.as_str(),
            _ => return None,
        };
        let second = match toks.get(1) {
            Some(Tok::Word(w)) => w.as_str(),
            Some(Tok::Ident(_)) => "",
            _ => "",
        };
        let ident = self.session_identity_for(None);
        let is_role_stmt = (first == "create"
            && (second == "role" || second == "user" || second == "sequence"))
            || (first == "alter" && (second == "role" || second == "user"))
            || (first == "drop" && (second == "role" || second == "user" || second == "sequence"))
            || first == "grant"
            || first == "revoke"
            || (first == "set" && (second == "role" || second == "session"))
            || (first == "reset" && second == "role")
            || (first == "alter" && second == "default");
        // Internal gateway channel: SELECT esuyo_role_verifier('x')
        if !is_role_stmt {
            if let Some(res) = self.try_internal_role_query(&toks, &ident) {
                return Some(res);
            }
            // ALTER TABLE ... OWNER TO (also handled here so the
            // planner never sees the unsupported form).
            if first == "alter" && second == "table" {
                if let Some(res) = self.try_alter_table_owner(&toks, &ident, cancel) {
                    return Some(res);
                }
            }
            return None;
        }
        Some(self.dispatch_role_statement(&toks, &ident, cancel))
    }

    fn try_internal_role_query(
        &self,
        toks: &[Tok],
        ident: &IdentitySnapshot,
    ) -> Option<Result<QueryResult>> {
        // SELECT esuyo_role_verifier('name') — superuser only.
        let words: Vec<&Tok> = toks.iter().collect();
        if words.len() < 4 {
            return None;
        }
        let is_select = matches!(words[0], Tok::Word(w) if w == "select");
        let is_fn = matches!(words.get(1), Some(Tok::Word(w)) if w == "esuyo_role_verifier");
        if !is_select || !is_fn {
            return None;
        }
        let arg = match words.get(3) {
            Some(Tok::Str(s)) => s.clone(),
            _ => {
                return Some(Err(parse_error(
                    "esuyo_role_verifier expects a role name literal",
                )))
            }
        };
        if !ident.superuser {
            return Some(Err(permission_denied(
                "must be superuser to inspect role verifiers",
            )));
        }
        let info = self.role_auth_info_string(&arg).unwrap_or_default();
        Some(
            crate::sql::value::ResultSet::from_rows(
                vec!["esuyo_role_verifier".to_string()],
                &[crate::sql::value::SqlType::Text],
                vec![vec![if info.is_empty() {
                    crate::sql::value::Value::Null
                } else {
                    crate::sql::value::Value::Text(info)
                }]],
            )
            .map(QueryResult::Rows),
        )
    }

    fn try_alter_table_owner(
        &self,
        toks: &[Tok],
        ident: &IdentitySnapshot,
        cancel: Option<&crate::sql::cancel::CancelToken>,
    ) -> Option<Result<QueryResult>> {
        let mut cur = Cursor::new(toks);
        cur.eat_word("alter");
        cur.eat_word("table");
        // optional IF EXISTS
        let if_exists = if cur.eat_word("if") {
            cur.eat_word("exists");
            true
        } else {
            false
        };
        let table = cur.object_name()?;
        if !cur.eat_word("owner") {
            return None;
        }
        if !cur.eat_word("to") {
            return Some(Err(parse_error("expected TO after OWNER")));
        }
        let new_owner = match cur.ident() {
            Some(n) => n,
            None => return Some(Err(parse_error("expected role name after OWNER TO"))),
        };
        if !cur.at_end() {
            return Some(Err(parse_error(
                "unexpected trailing tokens in ALTER TABLE OWNER TO",
            )));
        }
        if !self.table_exists(&table) {
            if if_exists {
                return Some(command("ALTER TABLE"));
            }
            return Some(Err(Error::TableNotFound(table.clone())));
        }
        if self.role_def(&new_owner).is_none() {
            return Some(Err(Error::UndefinedRole(new_owner.clone())));
        }
        if let Err(e) = self.require_owner(ident, &table, &table) {
            return Some(Err(e));
        }
        // N1: PostgreSQL requires the current role to be a member of
        // the new owner (unless superuser), mirroring SET ROLE.
        if !ident.superuser
            && !ident
                .catalog
                .is_member_of_any_inherit(&ident.current_user, &new_owner)
        {
            return Some(Err(permission_denied(format!(
                "must be able to SET ROLE \"{new_owner}\""
            ))));
        }
        let _roles_guard = self.roles_write_lock.lock();
        let res: Result<RoleCatalog> = {
            let mut cat = self.roles_snapshot();
            cat.owners.insert(table.clone(), new_owner.clone());
            cat.version = cat.version.wrapping_add(1);
            Ok(cat)
        };
        match res {
            Ok(cat) => Some(crate::sql::exec::commit_role_catalog(
                self,
                cat,
                "ALTER TABLE",
                cancel,
            )),
            Err(e) => Some(Err(e)),
        }
    }

    fn dispatch_role_statement(
        &self,
        toks: &[Tok],
        ident: &IdentitySnapshot,
        cancel: Option<&crate::sql::cancel::CancelToken>,
    ) -> Result<QueryResult> {
        let mut cur = Cursor::new(toks);
        let first = toks.first().cloned();
        match first {
            Some(Tok::Word(w)) if w == "create" => {
                if matches!(toks.get(1), Some(Tok::Word(x)) if x == "sequence") {
                    self.stmt_create_sequence(&mut cur, ident, cancel)
                } else {
                    self.stmt_create_role(&mut cur, ident, cancel)
                }
            }
            Some(Tok::Word(w)) if w == "drop" => {
                if matches!(toks.get(1), Some(Tok::Word(x)) if x == "sequence") {
                    self.stmt_drop_sequence(&mut cur, ident, cancel)
                } else {
                    self.stmt_drop_role(&mut cur, ident, cancel)
                }
            }
            Some(Tok::Word(w)) if w == "alter" => {
                if matches!(toks.get(1), Some(Tok::Word(x)) if x == "default") {
                    self.stmt_alter_default_privileges(&mut cur, ident, cancel)
                } else {
                    self.stmt_alter_role(&mut cur, ident, cancel)
                }
            }
            Some(Tok::Word(w)) if w == "grant" => self.stmt_grant(&mut cur, ident, cancel, false),
            Some(Tok::Word(w)) if w == "revoke" => self.stmt_grant(&mut cur, ident, cancel, true),
            Some(Tok::Word(w)) if w == "set" => self.stmt_set_role(&mut cur, ident),
            Some(Tok::Word(w)) if w == "reset" => self.stmt_reset_role(&mut cur, ident),
            _ => Err(parse_error("unsupported role statement")),
        }
    }

    fn parse_role_options(&self, cur: &mut Cursor, allow_in_role: bool) -> Result<RoleOptions> {
        let mut opts = RoleOptions::default();
        cur.eat_word("with");
        while let Some(w) = cur.peek_word().map(str::to_string) {
            match w.as_str() {
                "login" => {
                    cur.pos += 1;
                    opts.login = Some(true);
                }
                "nologin" => {
                    cur.pos += 1;
                    opts.login = Some(false);
                }
                "superuser" => {
                    cur.pos += 1;
                    opts.superuser = Some(true);
                }
                "nosuperuser" => {
                    cur.pos += 1;
                    opts.superuser = Some(false);
                }
                "inherit" => {
                    cur.pos += 1;
                    opts.inherit = Some(true);
                }
                "noinherit" => {
                    cur.pos += 1;
                    opts.inherit = Some(false);
                }
                "createrole" => {
                    cur.pos += 1;
                    opts.createrole = Some(true);
                }
                "nocreaterole" => {
                    cur.pos += 1;
                    opts.createrole = Some(false);
                }
                "createdb" => {
                    cur.pos += 1;
                    opts.createdb = Some(true);
                }
                "nocreatedb" => {
                    cur.pos += 1;
                    opts.createdb = Some(false);
                }
                "replication" | "noreplication" | "bypassrls" | "nobypassrls" => {
                    cur.pos += 1; // accepted, no effect (documented)
                }
                "encrypted" => {
                    cur.pos += 1;
                }
                "password" => {
                    cur.pos += 1;
                    if cur.eat_word("null") {
                        opts.password = Some(None);
                    } else {
                        match cur.string() {
                            Some(pw) => opts.password = Some(Some(pw)),
                            None => {
                                return Err(parse_error(
                                    "expected password literal or NULL after PASSWORD",
                                ))
                            }
                        }
                    }
                }
                "connection" => {
                    cur.pos += 1;
                    if !cur.eat_word("limit") {
                        return Err(parse_error("expected LIMIT after CONNECTION"));
                    }
                    let n = match cur.next() {
                        Some(Tok::Word(w)) => w
                            .parse::<i64>()
                            .map_err(|_| parse_error("expected integer CONNECTION LIMIT"))?,
                        _ => return Err(parse_error("expected integer CONNECTION LIMIT")),
                    };
                    opts.connlimit = Some(n);
                }
                "valid" => {
                    cur.pos += 1;
                    if !cur.eat_word("until") {
                        return Err(parse_error("expected UNTIL after VALID"));
                    }
                    if cur.eat_word("null") {
                        opts.valid_until_ns = Some(None);
                    } else {
                        match cur.string() {
                            Some(ts) => opts.valid_until_ns = Some(parse_timestamp_literal(&ts)?),
                            None => {
                                return Err(parse_error("expected timestamp after VALID UNTIL"))
                            }
                        }
                    }
                }
                "in" if allow_in_role => {
                    cur.pos += 1;
                    if !cur.eat_word("role") {
                        return Err(parse_error("expected ROLE after IN"));
                    }
                    loop {
                        match cur.ident() {
                            Some(r) => opts.in_role.push(r),
                            None => return Err(parse_error("expected role name in IN ROLE list")),
                        }
                        if !cur.eat_sym(',') {
                            break;
                        }
                    }
                }
                "role" if allow_in_role => {
                    // CREATE ROLE ... ROLE r1, r2 (granted roles)
                    cur.pos += 1;
                    loop {
                        match cur.ident() {
                            Some(r) => opts.in_role.push(r),
                            None => return Err(parse_error("expected role name in ROLE list")),
                        }
                        if !cur.eat_sym(',') {
                            break;
                        }
                    }
                }
                "admin" if allow_in_role => {
                    cur.pos += 1;
                    if !cur.eat_word("option") {
                        return Err(parse_error("expected OPTION after ADMIN"));
                    }
                    // accepted as part of membership grants elsewhere;
                    // in CREATE ROLE this carries no stored meaning.
                }
                _ => break,
            }
        }
        Ok(opts)
    }

    fn stmt_create_role(
        &self,
        cur: &mut Cursor,
        ident: &IdentitySnapshot,
        cancel: Option<&crate::sql::cancel::CancelToken>,
    ) -> Result<QueryResult> {
        cur.eat_word("create");
        let is_user = cur.eat_word("user");
        if !is_user {
            cur.eat_word("role");
        }
        let name = cur
            .ident()
            .ok_or_else(|| parse_error("expected role name after CREATE ROLE"))?;
        if !valid_role_name(&name) {
            return Err(parse_error(format!("invalid role name {name:?}")));
        }
        let opts = self.parse_role_options(cur, true)?;
        if !cur.at_end() {
            return Err(parse_error("unexpected tokens in CREATE ROLE"));
        }
        if self.enforcement_active(ident)
            && !ident.superuser
            && !ident
                .catalog
                .roles
                .get(&ident.current_user)
                .is_some_and(|r| r.createrole)
        {
            return Err(permission_denied("must be superuser to create a new role"));
        }
        // Last-superuser safety does not apply to creation, but a
        // createrole non-superuser may not create superusers.
        if self.enforcement_active(ident) && !ident.superuser && opts.superuser == Some(true) {
            return Err(permission_denied(
                "must be superuser to create a superuser role",
            ));
        }
        if self.role_def(&name).is_some() && ident.catalog.roles.contains_key(&name) {
            return Err(Error::DuplicateObject(format!(
                "role \"{name}\" already exists"
            )));
        }
        if self.role_def(&name).is_some() {
            // Virtual bootstrap row only: materialize it is allowed
            // (ALTER-equivalent), but CREATE of the bootstrap name is
            // a duplicate like PostgreSQL.
            return Err(Error::DuplicateObject(format!(
                "role \"{name}\" already exists"
            )));
        }
        let (verifier, md5_hex) = match &opts.password {
            Some(Some(pw)) => make_verifiers(pw, &name)?,
            _ => (String::new(), String::new()),
        };
        let (cat, _guard) = self.mutate_catalog(|cat, _eng| {
            for r in &opts.in_role {
                if !cat.roles.contains_key(r) && r != &name {
                    return Err(Error::UndefinedRole(r.clone()));
                }
            }
            let oid = cat.next_oid.max(11);
            cat.next_oid = oid + 1;
            let mut role = RoleDef::new(oid, &name);
            role.login = opts.login.unwrap_or(is_user);
            role.superuser = opts.superuser.unwrap_or(false);
            role.inherit = opts.inherit.unwrap_or(true);
            role.createrole = opts.createrole.unwrap_or(false);
            role.createdb = opts.createdb.unwrap_or(false);
            role.connlimit = opts.connlimit.unwrap_or(-1);
            role.valid_until_ns = opts.valid_until_ns.flatten();
            if opts.password.is_some() {
                role.verifier = if verifier.is_empty() {
                    None
                } else {
                    Some(verifier.clone())
                };
                role.md5_hex = if md5_hex.is_empty() {
                    None
                } else {
                    Some(md5_hex.clone())
                };
            }
            cat.roles.insert(name.clone(), role);
            for r in &opts.in_role {
                cat.memberships
                    .entry(name.clone())
                    .or_default()
                    .insert(r.clone(), false);
                // Grantor = the granted role (PostgreSQL's CREATE ROLE
                // IN ROLE semantics); the executor is not retained by
                // the mutate closure.
                cat.membership_grantors
                    .insert((name.clone(), r.clone(), r.clone()), false);
            }
            Ok(())
        })?;
        crate::sql::exec::commit_role_catalog(self, cat, "CREATE ROLE", cancel)
    }

    fn stmt_alter_role(
        &self,
        cur: &mut Cursor,
        ident: &IdentitySnapshot,
        cancel: Option<&crate::sql::cancel::CancelToken>,
    ) -> Result<QueryResult> {
        cur.eat_word("alter");
        cur.eat_word("user");
        cur.eat_word("role");
        let name = cur
            .ident()
            .ok_or_else(|| parse_error("expected role name after ALTER ROLE"))?;
        // RENAME TO form
        if cur.eat_word("rename") {
            if !cur.eat_word("to") {
                return Err(parse_error("expected TO after RENAME"));
            }
            let new_name = cur
                .ident()
                .ok_or_else(|| parse_error("expected new role name after RENAME TO"))?;
            if !cur.at_end() {
                return Err(parse_error("unexpected tokens in ALTER ROLE RENAME"));
            }
            if !valid_role_name(&new_name) {
                return Err(parse_error(format!("invalid role name {new_name:?}")));
            }
            if !self.can_admin_role(ident, &name) && ident.current_user != name {
                return Err(permission_denied("must be superuser to rename a role"));
            }
            if self.role_def(&new_name).is_some() {
                return Err(Error::DuplicateObject(format!(
                    "role \"{new_name}\" already exists"
                )));
            }
            if self.role_def(&name).is_none() {
                return Err(Error::UndefinedRole(name.clone()));
            }
            let (cat, _guard) = self.mutate_catalog(|cat, eng| {
                let mut role = eng.ensure_real_role(cat, &name)?;
                cat.roles.remove(&name);
                role.name = new_name.clone();
                cat.roles.insert(new_name.clone(), role);
                if let Some(m) = cat.memberships.remove(&name) {
                    cat.memberships.insert(new_name.clone(), m);
                }
                for granted in cat.memberships.values_mut() {
                    if let Some(admin) = granted.remove(&name) {
                        granted.insert(new_name.clone(), admin);
                    }
                }
                for owner in cat.owners.values_mut() {
                    if *owner == name {
                        *owner = new_name.clone();
                    }
                }
                // grantee keys
                let gkeys: Vec<(String, String)> = cat
                    .table_grants
                    .keys()
                    .filter(|(_, g)| g == &name)
                    .cloned()
                    .collect();
                for (t, _) in gkeys {
                    if let Some(v) = cat.table_grants.remove(&(t.clone(), name.clone())) {
                        cat.table_grants.insert((t, new_name.clone()), v);
                    }
                }
                let ckeys: Vec<(String, String, String)> = cat
                    .column_grants
                    .keys()
                    .filter(|(_, _, g)| g == &name)
                    .cloned()
                    .collect();
                for (t, c, _) in ckeys {
                    if let Some(v) = cat
                        .column_grants
                        .remove(&(t.clone(), c.clone(), name.clone()))
                    {
                        cat.column_grants.insert((t, c, new_name.clone()), v);
                    }
                }
                // grantor maps + sequence grants: rename grantee and
                // grantor occurrences of the role.
                let tg: Vec<GrantorRec3> = cat
                    .table_grant_grantors
                    .iter()
                    .filter(|((_, g, gr), _)| g == &name || gr == &name)
                    .map(|(k, v)| (k.clone(), *v))
                    .collect();
                for ((t, g, gr), v) in tg {
                    cat.table_grant_grantors
                        .remove(&(t.clone(), g.clone(), gr.clone()));
                    cat.table_grant_grantors.insert(
                        (
                            t,
                            if g == name { new_name.clone() } else { g },
                            if gr == name { new_name.clone() } else { gr },
                        ),
                        v,
                    );
                }
                let cg: Vec<GrantorRec4> = cat
                    .column_grant_grantors
                    .iter()
                    .filter(|((_, _, g, gr), _)| g == &name || gr == &name)
                    .map(|(k, v)| (k.clone(), *v))
                    .collect();
                for ((t, c, g, gr), v) in cg {
                    cat.column_grant_grantors.remove(&(
                        t.clone(),
                        c.clone(),
                        g.clone(),
                        gr.clone(),
                    ));
                    cat.column_grant_grantors.insert(
                        (
                            t,
                            c,
                            if g == name { new_name.clone() } else { g },
                            if gr == name { new_name.clone() } else { gr },
                        ),
                        v,
                    );
                }
                let mg: Vec<((String, String, String), bool)> = cat
                    .membership_grantors
                    .iter()
                    .filter(|((m, r, gr), _)| m == &name || r == &name || gr == &name)
                    .map(|(k, v)| (k.clone(), *v))
                    .collect();
                for ((m, r, gr), v) in mg {
                    cat.membership_grantors
                        .remove(&(m.clone(), r.clone(), gr.clone()));
                    cat.membership_grantors.insert(
                        (
                            if m == name { new_name.clone() } else { m },
                            if r == name { new_name.clone() } else { r },
                            if gr == name { new_name.clone() } else { gr },
                        ),
                        v,
                    );
                }
                let sg: Vec<((String, String), (u8, bool))> = cat
                    .sequence_grants
                    .iter()
                    .filter(|((_, g), _)| g == &name)
                    .map(|(k, v)| (k.clone(), *v))
                    .collect();
                for ((s, _), v) in sg {
                    cat.sequence_grants.remove(&(s.clone(), name.clone()));
                    cat.sequence_grants.insert((s, new_name.clone()), v);
                }
                let sgg: Vec<GrantorRec3> = cat
                    .sequence_grant_grantors
                    .iter()
                    .filter(|((_, g, gr), _)| g == &name || gr == &name)
                    .map(|(k, v)| (k.clone(), *v))
                    .collect();
                for ((s, g, gr), v) in sgg {
                    cat.sequence_grant_grantors
                        .remove(&(s.clone(), g.clone(), gr.clone()));
                    cat.sequence_grant_grantors.insert(
                        (
                            s,
                            if g == name { new_name.clone() } else { g },
                            if gr == name { new_name.clone() } else { gr },
                        ),
                        v,
                    );
                }
                // default-privilege keys referencing the role
                let dp: Vec<((String, String), u8)> = cat
                    .default_privs
                    .iter()
                    .filter(|((c, g), _)| c == &name || g == &name)
                    .map(|(k, v)| (k.clone(), *v))
                    .collect();
                for ((c, g), v) in dp {
                    cat.default_privs.remove(&(c.clone(), g.clone()));
                    cat.default_privs.insert(
                        (
                            if c == name { new_name.clone() } else { c },
                            if g == name { new_name.clone() } else { g },
                        ),
                        v,
                    );
                }
                // sessions follow the rename for live identity
                Ok(())
            })?;
            // Live sessions for the old name follow the rename.
            {
                let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
                for s in sessions.values_mut() {
                    if s.session_user == name {
                        s.session_user = new_name.clone();
                    }
                    if s.current_user == name {
                        s.current_user = new_name.clone();
                    }
                    s.cached_version = u64::MAX;
                }
            }
            return crate::sql::exec::commit_role_catalog(self, cat, "ALTER ROLE", cancel);
        }
        // SET / RESET configuration forms: accepted as no-ops
        // (documented; role config storage is out of scope).
        if cur.peek_word() == Some("set") {
            cur.pos += 1;
            return command("ALTER ROLE");
        }
        if cur.peek_word() == Some("reset") {
            cur.pos += 1;
            return command("ALTER ROLE");
        }
        let opts = self.parse_role_options(cur, false)?;
        if !cur.at_end() {
            return Err(parse_error("unexpected tokens in ALTER ROLE"));
        }
        let is_self = ident.current_user == name;
        if self.enforcement_active(ident)
            && !ident.superuser
            && !is_self
            && !self.can_admin_role(ident, &name)
        {
            return Err(permission_denied(
                "must be superuser (or the role itself) to alter a role",
            ));
        }
        if self.enforcement_active(ident) && !ident.superuser && opts.superuser.is_some() {
            return Err(permission_denied(
                "must be superuser to change superuser status",
            ));
        }
        if self.role_def(&name).is_none() {
            return Err(Error::UndefinedRole(name.clone()));
        }
        // Last-superuser guard.
        if opts.superuser == Some(false) {
            let cat = self.roles_snapshot();
            let supers: Vec<String> = self
                .all_role_defs_in(&cat)
                .into_iter()
                .filter(|r| r.superuser)
                .map(|r| r.name)
                .collect();
            if supers.len() <= 1 && supers.first().is_some_and(|s| s == &name) {
                return Err(permission_denied(format!(
                    "cannot remove superuser status from role \"{name}\" because it is the last superuser"
                )));
            }
        }
        let (verifier, md5_hex) = match &opts.password {
            Some(Some(pw)) => make_verifiers(pw, &name)?,
            _ => (String::new(), String::new()),
        };
        let has_password_opt = opts.password.is_some();
        let (cat, _guard) = self.mutate_catalog(|cat, eng| {
            let mut role = eng.ensure_real_role(cat, &name)?;
            if let Some(v) = opts.login {
                role.login = v;
            }
            if let Some(v) = opts.superuser {
                role.superuser = v;
            }
            if let Some(v) = opts.inherit {
                role.inherit = v;
            }
            if let Some(v) = opts.createrole {
                role.createrole = v;
            }
            if let Some(v) = opts.createdb {
                role.createdb = v;
            }
            if let Some(v) = opts.connlimit {
                role.connlimit = v;
            }
            if let Some(v) = &opts.valid_until_ns {
                role.valid_until_ns = *v;
            }
            if has_password_opt {
                role.verifier = if verifier.is_empty() {
                    None
                } else {
                    Some(verifier.clone())
                };
                role.md5_hex = if md5_hex.is_empty() {
                    None
                } else {
                    Some(md5_hex.clone())
                };
            }
            cat.roles.insert(name.clone(), role);
            Ok(())
        })?;
        crate::sql::exec::commit_role_catalog(self, cat, "ALTER ROLE", cancel)
    }

    fn stmt_drop_role(
        &self,
        cur: &mut Cursor,
        ident: &IdentitySnapshot,
        cancel: Option<&crate::sql::cancel::CancelToken>,
    ) -> Result<QueryResult> {
        cur.eat_word("drop");
        cur.eat_word("user");
        cur.eat_word("role");
        let if_exists = if cur.eat_word("if") {
            if !cur.eat_word("exists") {
                return Err(parse_error("expected EXISTS after IF in DROP ROLE"));
            }
            true
        } else {
            false
        };
        let mut names = Vec::new();
        loop {
            match cur.ident() {
                Some(n) => names.push(n),
                None => return Err(parse_error("expected role name in DROP ROLE")),
            }
            if !cur.eat_sym(',') {
                break;
            }
        }
        if !cur.at_end() {
            return Err(parse_error("unexpected tokens in DROP ROLE"));
        }
        for name in &names {
            if self.role_def(name).is_none() {
                if if_exists {
                    continue;
                }
                return Err(Error::UndefinedRole(name.clone()));
            }
            if !self.can_admin_role(ident, name) {
                return Err(permission_denied("must be superuser to drop a role"));
            }
        }
        let drop_names: Vec<String> = names
            .iter()
            .filter(|n| self.role_def(n).is_some())
            .cloned()
            .collect();
        if drop_names.is_empty() {
            return command("DROP ROLE");
        }
        let (cat, _guard) = self.mutate_catalog(|cat, eng| {
            // Last-superuser guard across the whole drop set.
            let supers: Vec<String> = eng
                .all_role_defs_in(cat)
                .into_iter()
                .filter(|r| r.superuser)
                .map(|r| r.name)
                .collect();
            let remaining = supers.iter().filter(|s| !drop_names.contains(s)).count();
            if remaining == 0 && !supers.is_empty() {
                return Err(permission_denied(
                    "cannot drop the last superuser role",
                ));
            }
            for name in &drop_names {
                let owned: Vec<String> = cat
                    .owners
                    .iter()
                    .filter(|(_, o)| o == &name)
                    .map(|(k, _)| k.clone())
                    .collect();
                if !owned.is_empty() {
                    return Err(Error::DependentColumn(format!(
                        "role \"{name}\" cannot be dropped because it owns objects (first: {}); reassign ownership first",
                        owned[0]
                    )));
                }
                let has_grants = cat.table_grants.keys().any(|(_, g)| g == name)
                    || cat.column_grants.keys().any(|(_, _, g)| g == name);
                if has_grants {
                    return Err(Error::DependentColumn(format!(
                        "role \"{name}\" cannot be dropped because it holds table privileges; revoke them first"
                    )));
                }
                eng.ensure_real_role(cat, name)?;
                cat.roles.remove(name);
                cat.memberships.remove(name);
                for granted in cat.memberships.values_mut() {
                    granted.remove(name);
                }
                cat.table_grant_grantors
                    .retain(|(_, g, gr), _| g != name && gr != name);
                cat.column_grant_grantors
                    .retain(|(_, _, g, gr), _| g != name && gr != name);
                cat.membership_grantors
                    .retain(|(m, r, gr), _| m != name && r != name && gr != name);
                cat.sequence_grants.retain(|(_, g), _| g != name);
                cat.sequence_grant_grantors
                    .retain(|(_, g, gr), _| g != name && gr != name);
                cat.default_privs.retain(|(c, g), _| c != name && g != name);
            }
            Ok(())
        })?;
        crate::sql::exec::commit_role_catalog(self, cat, "DROP ROLE", cancel)
    }

    fn stmt_set_role(&self, cur: &mut Cursor, ident: &IdentitySnapshot) -> Result<QueryResult> {
        cur.eat_word("set");
        if cur.eat_word("session") {
            if !cur.eat_word("authorization") {
                return Err(parse_error("expected AUTHORIZATION after SET SESSION"));
            }
            // SET SESSION AUTHORIZATION user | DEFAULT
            let target = if cur.eat_word("default") {
                ident.session_user.clone()
            } else if cur.eat_word("none") {
                return Err(permission_denied(
                    "SET SESSION AUTHORIZATION NONE is not supported",
                ));
            } else {
                match cur.ident() {
                    Some(n) => n,
                    None => {
                        return Err(parse_error(
                            "expected user name after SET SESSION AUTHORIZATION",
                        ))
                    }
                }
            };
            if !cur.at_end() {
                return Err(parse_error(
                    "unexpected tokens in SET SESSION AUTHORIZATION",
                ));
            }
            // PostgreSQL: a nonexistent role is 22023 (checked for
            // superusers too); setting the session authorization to
            // one's own name is allowed for any role (A2); anything
            // else requires superuser.
            if self.role_def(&target).is_none() && target != ident.bootstrap_user {
                return Err(Error::InvalidParameterValue(format!(
                    "role \"{target}\" does not exist"
                )));
            }
            if self.enforcement_active(ident) && !ident.superuser && target != ident.session_user {
                return Err(permission_denied(format!(
                    "permission denied to set session authorization \"{target}\""
                )));
            }
            let sid = crate::sql::sequences::current_session_id();
            self.register_role_session(sid, &target);
            return command("SET");
        }
        if !cur.eat_word("role") {
            // SET <other GUC> is handled by the pg layer / planner.
            return Err(parse_error("unsupported SET form in role handling"));
        }
        let target: Option<String> = if cur.eat_word("none") || cur.eat_word("default") {
            None
        } else {
            Some(
                cur.ident()
                    .ok_or_else(|| parse_error("expected role name after SET ROLE"))?,
            )
        };
        if !cur.at_end() {
            return Err(parse_error("unexpected tokens in SET ROLE"));
        }
        let sid = crate::sql::sequences::current_session_id();
        // Ensure a session entry exists (embedded SET ROLE sessions).
        {
            let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
            sessions.entry(sid).or_insert_with(|| SessionRole {
                session_user: ident.session_user.clone(),
                current_user: ident.session_user.clone(),
                cached_version: u64::MAX,
                effective: BTreeSet::new(),
                superuser: false,
            });
        }
        match target {
            None => {
                let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(s) = sessions.get_mut(&sid) {
                    s.current_user = s.session_user.clone();
                    s.cached_version = u64::MAX;
                }
            }
            Some(t) => {
                // PostgreSQL checks existence first (22023 for a
                // nonexistent role, superusers included), then
                // membership. The membership test ignores INHERIT
                // flags (A1): NOINHERIT suppresses automatic
                // inheritance, not the right to SET ROLE to a role
                // one is a (transitive) member of.
                if self.role_def(&t).is_none() && t != ident.bootstrap_user {
                    return Err(Error::InvalidParameterValue(format!(
                        "role \"{t}\" does not exist"
                    )));
                }
                if self.enforcement_active(ident)
                    && !ident.superuser
                    && !ident
                        .catalog
                        .is_member_of_any_inherit(&ident.session_user, &t)
                {
                    return Err(permission_denied(format!(
                        "permission denied to set role \"{t}\""
                    )));
                }
                let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(s) = sessions.get_mut(&sid) {
                    s.current_user = t;
                    s.cached_version = u64::MAX;
                }
            }
        }
        command("SET")
    }

    fn stmt_reset_role(&self, cur: &mut Cursor, ident: &IdentitySnapshot) -> Result<QueryResult> {
        cur.eat_word("reset");
        if !cur.eat_word("role") {
            return Err(parse_error("expected ROLE after RESET"));
        }
        if !cur.at_end() {
            return Err(parse_error("unexpected tokens in RESET ROLE"));
        }
        let sid = crate::sql::sequences::current_session_id();
        let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
        match sessions.get_mut(&sid) {
            Some(s) => {
                s.current_user = s.session_user.clone();
                s.cached_version = u64::MAX;
            }
            None => {
                // No registered session: nothing to reset.
                let _ = ident;
            }
        }
        command("RESET")
    }

    // -- GRANT / REVOKE ------------------------------------------------

    fn parse_privilege_list(&self, cur: &mut Cursor) -> Result<Vec<(u8, Option<Vec<String>>)>> {
        // Returns one entry per privilege: (bit, column list if the
        // `PRIV (cols)` form was used for that privilege). Column
        // lists are kept per-privilege: `GRANT SELECT (a), UPDATE (b)`
        // must grant SELECT only on `a` and UPDATE only on `b`.
        let mut specs: Vec<(u8, Option<Vec<String>>)> = Vec::new();
        loop {
            let w = match cur.peek_word().map(str::to_string) {
                Some(w) => w,
                None => return Err(parse_error("expected privilege name")),
            };
            if w == "all" {
                cur.pos += 1;
                cur.eat_word("privileges");
                specs.push((PRIV_ALL, None));
            } else if let Some(bit) = priv_bit(&w) {
                cur.pos += 1;
                let mut columns: Option<Vec<String>> = None;
                if matches!(
                    bit,
                    PRIV_SELECT | PRIV_UPDATE | PRIV_INSERT | PRIV_REFERENCES
                ) && cur.eat_sym('(')
                {
                    let mut cols = Vec::new();
                    loop {
                        match cur.ident() {
                            Some(c) => cols.push(c),
                            None => {
                                return Err(parse_error("expected column name in privilege list"))
                            }
                        }
                        if !cur.eat_sym(',') {
                            break;
                        }
                    }
                    if !cur.eat_sym(')') {
                        return Err(parse_error("expected ) after column privilege list"));
                    }
                    columns = Some(cols);
                }
                specs.push((bit, columns));
            } else {
                return Err(parse_error(format!("unknown privilege {w:?}")));
            }
            if !cur.eat_sym(',') {
                break;
            }
            // A comma could also separate ON targets later only after
            // TO; here commas separate privileges. But `GRANT SELECT,
            // INSERT ON t` is handled; `GRANT SELECT ON t1, t2` has ON
            // before the comma, so this loop is safe.
            if matches!(cur.peek(), Some(Tok::Word(x)) if x == "on") {
                return Err(parse_error("unexpected ON in privilege list"));
            }
        }
        Ok(specs)
    }

    /// Parse an optional trailing `GRANTED BY <role>`. N2: PostgreSQL
    /// refuses any grantor other than the current user (0A000).
    fn parse_granted_by(cur: &mut Cursor, ident: &IdentitySnapshot) -> Result<()> {
        if cur.eat_word("granted") {
            if !cur.eat_word("by") {
                return Err(parse_error("expected BY after GRANTED"));
            }
            let grantor = cur
                .ident()
                .ok_or_else(|| parse_error("expected role name after GRANTED BY"))?;
            if grantor != ident.current_user {
                return Err(Error::Unsupported(
                    "grantor must be current user".to_string(),
                ));
            }
        }
        Ok(())
    }

    fn parse_grantees(&self, cur: &mut Cursor) -> Result<Vec<String>> {
        let mut out = Vec::new();
        loop {
            if cur.eat_word("public") {
                out.push(PUBLIC_GRANTEE.to_string());
            } else {
                match cur.ident() {
                    Some(n) => out.push(n),
                    None => return Err(parse_error("expected grantee role name")),
                }
            }
            if !cur.eat_sym(',') {
                break;
            }
        }
        Ok(out)
    }

    fn grantor_may_grant(
        &self,
        ident: &IdentitySnapshot,
        table: &str,
        specs: &[(u8, Option<Vec<String>>)],
    ) -> bool {
        if !self.enforcement_active(ident) || ident.superuser {
            return true;
        }
        let owner = ident
            .catalog
            .owners
            .get(table)
            .cloned()
            .unwrap_or_else(|| ident.bootstrap_user.clone());
        if ident.effective.contains(&owner) {
            return true;
        }
        // Existing grant with GRANT OPTION covering the request. A
        // table-level grant option covers column grants; a
        // column-level grant option covers only its own columns
        // (PostgreSQL: GRANT SELECT (b) with only (a) grant option
        // is refused 42501). Each privilege spec is checked with its
        // own bit and column scope.
        specs.iter().all(|(bits, columns)| {
            let bits = *bits;
            let table_go = ident.effective.iter().any(|g| {
                ident
                    .catalog
                    .table_grants
                    .get(&(table.to_string(), g.clone()))
                    .is_some_and(|(have, go)| *go && (have & bits) == bits)
            });
            if table_go {
                return true;
            }
            match columns {
                Some(cols) => cols.iter().all(|c| {
                    ident.effective.iter().any(|g| {
                        ident
                            .catalog
                            .column_grants
                            .get(&(table.to_string(), c.clone(), g.clone()))
                            .is_some_and(|(have, go)| *go && (have & bits) == bits)
                    })
                }),
                None => false,
            }
        })
    }

    fn stmt_grant(
        &self,
        cur: &mut Cursor,
        ident: &IdentitySnapshot,
        cancel: Option<&crate::sql::cancel::CancelToken>,
        revoke: bool,
    ) -> Result<QueryResult> {
        cur.next(); // GRANT / REVOKE
        let mut grant_option_for = false;
        if revoke && cur.eat_word("grant") {
            if !cur.eat_word("option") {
                return Err(parse_error(
                    "expected OPTION after GRANT in REVOKE GRANT OPTION FOR",
                ));
            }
            if !cur.eat_word("for") {
                return Err(parse_error("expected FOR in REVOKE GRANT OPTION FOR"));
            }
            grant_option_for = true;
        }
        // Membership form: GRANT role TO role / REVOKE role FROM role.
        // Detect: next tokens are role name(s) followed by TO (grant)
        // — privilege keywords are checked first.
        let first_word = cur.peek_word().unwrap_or("").to_string();
        if revoke && first_word == "admin" {
            return self.stmt_grant_membership(cur, ident, cancel, revoke, true);
        }
        let is_priv_start = priv_bit(&first_word).is_some()
            || matches!(first_word.as_str(), "all" | "usage" | "execute");
        if !is_priv_start {
            return self.stmt_grant_membership(cur, ident, cancel, revoke, false);
        }
        // ON FUNCTION form (EXECUTE privilege).
        let is_function = {
            let mut found = false;
            let mut i = cur.pos;
            while i < cur.toks.len() {
                if matches!(cur.toks.get(i), Some(Tok::Word(w)) if w == "on")
                    && matches!(cur.toks.get(i + 1), Some(Tok::Word(w)) if w == "function" || w == "procedure")
                {
                    found = true;
                    break;
                }
                if matches!(cur.toks.get(i), Some(Tok::Word(w)) if w == "to" || w == "from") {
                    break;
                }
                i += 1;
            }
            found
        };
        if is_function {
            return self.stmt_grant_function(cur, ident, cancel, revoke, grant_option_for);
        }
        // ON SEQUENCE form (SELECT/UPDATE overlap table privileges,
        // so look ahead for the ON SEQUENCE keywords).
        let is_sequence = {
            let mut seq = false;
            let mut i = cur.pos;
            while i < cur.toks.len() {
                if matches!(cur.toks.get(i), Some(Tok::Word(w)) if w == "on")
                    && matches!(cur.toks.get(i + 1), Some(Tok::Word(w)) if w == "sequence")
                {
                    seq = true;
                    break;
                }
                if matches!(cur.toks.get(i), Some(Tok::Word(w)) if w == "to" || w == "from") {
                    break;
                }
                i += 1;
            }
            seq
        };
        if is_sequence {
            return self.stmt_grant_sequence(cur, ident, cancel, revoke, grant_option_for);
        }
        let specs = self.parse_privilege_list(cur)?;
        if !cur.eat_word("on") {
            return Err(parse_error("expected ON in GRANT/REVOKE"));
        }
        // ON TABLE t[, ...] | ON ALL TABLES IN SCHEMA public
        cur.eat_word("table");
        let mut tables: Vec<String> = Vec::new();
        let mut all_tables = false;
        if cur.eat_word("all") {
            if !cur.eat_word("tables") {
                return Err(parse_error("expected TABLES after ALL"));
            }
            if cur.eat_word("in") {
                if !cur.eat_word("schema") {
                    return Err(parse_error("expected SCHEMA after IN"));
                }
                let schema = cur
                    .ident()
                    .ok_or_else(|| parse_error("expected schema name"))?;
                if schema != "public" {
                    return Err(parse_error(format!(
                        "unsupported schema {schema:?} in ON ALL TABLES (only public)"
                    )));
                }
            }
            all_tables = true;
        } else {
            loop {
                match cur.object_name() {
                    Some(t) => tables.push(t),
                    None => return Err(parse_error("expected table name in GRANT/REVOKE ON")),
                }
                if !cur.eat_sym(',') {
                    break;
                }
            }
        }
        if revoke {
            if !cur.eat_word("from") {
                return Err(parse_error("expected FROM in REVOKE"));
            }
        } else if !cur.eat_word("to") {
            return Err(parse_error("expected TO in GRANT"));
        }
        let grantees = self.parse_grantees(cur)?;
        let mut with_grant_option = false;
        let mut cascade = false;
        if !revoke {
            if cur.eat_word("with") {
                if !cur.eat_word("grant") || !cur.eat_word("option") {
                    return Err(parse_error("expected GRANT OPTION after WITH"));
                }
                with_grant_option = true;
            }
        } else {
            cascade = cur.eat_word("cascade");
            if !cascade {
                cur.eat_word("restrict");
            }
        }
        Self::parse_granted_by(cur, ident)?;
        if !cur.at_end() {
            return Err(parse_error("unexpected trailing tokens in GRANT/REVOKE"));
        }
        if all_tables {
            tables = crate::sql::pg_compat::user_table_names(self);
            tables.extend(self.view_names());
        }
        // Validate targets and authorization for every table first.
        for t in &tables {
            if !self.table_exists(t) && !self.view_exists(t) {
                return Err(Error::TableNotFound(t.clone()));
            }
            for (_bits, columns) in &specs {
                if let Some(cols) = columns {
                    if let Ok(handle) = self.lookup_table(t) {
                        let schema_cols: Vec<String> =
                            handle.schema().iter().map(|c| c.name.clone()).collect();
                        for c in cols {
                            if !schema_cols.contains(c) {
                                return Err(Error::UnknownColumn(c.clone()));
                            }
                        }
                    }
                }
            }
            if !self.grantor_may_grant(ident, t, &specs) {
                return Err(denied_table(t));
            }
        }
        for g in &grantees {
            if g != PUBLIC_GRANTEE && self.role_def(g).is_none() {
                return Err(Error::UndefinedRole(g.clone()));
            }
        }
        let executor = ident.current_user.clone();
        let bootstrap = ident.bootstrap_user.clone();
        let (cat, _guard) = self.mutate_catalog(|cat, _eng| {
            for t in &tables {
                let owner = cat
                    .owners
                    .get(t)
                    .cloned()
                    .unwrap_or_else(|| bootstrap.clone());
                let executor_all = ident.superuser || ident.effective.contains(&owner);
                for g in &grantees {
                    for (bits, columns) in &specs {
                        let bits = *bits;
                        if revoke {
                            if let Some(cols) = columns {
                                for c in cols {
                                    cat.revoke_column_grant_cascade(
                                        t,
                                        c,
                                        g,
                                        bits,
                                        grant_option_for,
                                        cascade,
                                        executor_all,
                                        &executor,
                                    )?;
                                }
                            } else {
                                cat.revoke_table_grant_cascade(
                                    t,
                                    g,
                                    bits,
                                    grant_option_for,
                                    cascade,
                                    executor_all,
                                    &executor,
                                )?;
                            }
                        } else if let Some(cols) = columns {
                            for c in cols {
                                let entry = cat
                                    .column_grants
                                    .entry((t.clone(), c.clone(), g.clone()))
                                    .or_insert((0, false));
                                entry.0 |= bits;
                                if with_grant_option {
                                    entry.1 = true;
                                }
                                let rec = cat
                                    .column_grant_grantors
                                    .entry((t.clone(), c.clone(), g.clone(), executor.clone()))
                                    .or_insert((0, false));
                                rec.0 |= bits;
                                if with_grant_option {
                                    rec.1 = true;
                                }
                            }
                        } else {
                            let entry = cat
                                .table_grants
                                .entry((t.clone(), g.clone()))
                                .or_insert((0, false));
                            entry.0 |= bits;
                            if with_grant_option {
                                entry.1 = true;
                            }
                            let rec = cat
                                .table_grant_grantors
                                .entry((t.clone(), g.clone(), executor.clone()))
                                .or_insert((0, false));
                            rec.0 |= bits;
                            if with_grant_option {
                                rec.1 = true;
                            }
                        }
                    }
                }
            }
            // Prune zero entries for a tidy catalog.
            if revoke {
                cat.table_grants.retain(|_, (b, go)| *b != 0 || *go);
                cat.column_grants.retain(|_, (b, go)| *b != 0 || *go);
            }
            Ok(())
        })?;
        let tag = if revoke { "REVOKE" } else { "GRANT" };
        crate::sql::exec::commit_role_catalog(self, cat, tag, cancel)
    }

    fn stmt_grant_membership(
        &self,
        cur: &mut Cursor,
        ident: &IdentitySnapshot,
        cancel: Option<&crate::sql::cancel::CancelToken>,
        revoke: bool,
        admin_option_for: bool,
    ) -> Result<QueryResult> {
        if admin_option_for {
            // REVOKE ADMIN OPTION FOR role FROM member
            if !cur.eat_word("admin") || !cur.eat_word("option") || !cur.eat_word("for") {
                return Err(parse_error(
                    "expected ADMIN OPTION FOR in REVOKE ADMIN OPTION FOR",
                ));
            }
        }
        let mut roles = Vec::new();
        loop {
            match cur.ident() {
                Some(r) => roles.push(r),
                None => return Err(parse_error("expected role name in GRANT/REVOKE role form")),
            }
            if !cur.eat_sym(',') {
                break;
            }
        }
        if revoke {
            if !cur.eat_word("from") {
                return Err(parse_error("expected FROM in REVOKE role form"));
            }
        } else if !cur.eat_word("to") {
            return Err(parse_error("expected TO in GRANT role form"));
        }
        let members = self.parse_grantees(cur)?;
        let mut with_admin = false;
        let mut cascade = false;
        if cur.eat_word("with") {
            if !cur.eat_word("admin") || !cur.eat_word("option") {
                return Err(parse_error("expected ADMIN OPTION after WITH"));
            }
            with_admin = true;
        }
        if revoke {
            cascade = cur.eat_word("cascade");
            if !cascade {
                cur.eat_word("restrict");
            }
        }
        Self::parse_granted_by(cur, ident)?;
        if !cur.at_end() {
            return Err(parse_error(
                "unexpected trailing tokens in GRANT/REVOKE role form",
            ));
        }
        for r in &roles {
            if self.role_def(r).is_none() {
                return Err(Error::UndefinedRole(r.clone()));
            }
        }
        for m in &members {
            if self.role_def(m).is_none() {
                return Err(Error::UndefinedRole(m.clone()));
            }
        }
        if self.enforcement_active(ident) && !ident.superuser {
            let admin = ident.catalog.admin_roles(&ident.current_user);
            let createrole = ident
                .catalog
                .roles
                .get(&ident.current_user)
                .is_some_and(|r| r.createrole);
            for r in &roles {
                if !admin.contains(r) && !createrole {
                    return Err(permission_denied(format!(
                        "must be superuser to grant role \"{r}\""
                    )));
                }
            }
        }
        let executor = ident.current_user.clone();
        let (cat, _guard) = self.mutate_catalog(|cat, _eng| {
            for m in &members {
                for r in &roles {
                    if revoke {
                        // The granted role itself (and superusers)
                        // revoke every grantor's record; anyone else
                        // only their own.
                        let executor_all = ident.superuser || executor == *r;
                        cat.revoke_membership_cascade(
                            m,
                            r,
                            admin_option_for,
                            cascade,
                            executor_all,
                            &executor,
                        )?;
                        continue;
                    }
                    if m == r {
                        return Err(Error::InvalidGrantOperation(format!(
                            "role \"{m}\" is a member of role \"{r}\""
                        )));
                    }
                    // Cycle check (grant only): adding m -> r must
                    // not create a loop. PostgreSQL: 0LP01.
                    if cat.is_member_of(r, m) {
                        return Err(Error::InvalidGrantOperation(format!(
                            "role \"{m}\" is a member of role \"{r}\""
                        )));
                    }
                    {
                        let e = cat
                            .memberships
                            .entry(m.clone())
                            .or_default()
                            .entry(r.clone())
                            .or_insert(false);
                        if with_admin {
                            *e = true;
                        }
                    }
                    {
                        let rec = cat
                            .membership_grantors
                            .entry((m.clone(), r.clone(), executor.clone()))
                            .or_insert(false);
                        if with_admin {
                            *rec = true;
                        }
                    }
                    // Materialize the member row if it was the
                    // virtual bootstrap role.
                    if !cat.roles.contains_key(m) {
                        let mut def = RoleDef::new(10, m);
                        def.login = true;
                        def.superuser = m == &ident.bootstrap_user;
                        cat.roles.insert(m.clone(), def);
                    }
                }
            }
            Ok(())
        })?;
        let tag = if revoke { "REVOKE ROLE" } else { "GRANT ROLE" };
        crate::sql::exec::commit_role_catalog(self, cat, tag, cancel)
    }

    fn grantor_may_grant_sequence(&self, ident: &IdentitySnapshot, seq: &str, bits: u8) -> bool {
        if !self.enforcement_active(ident) || ident.superuser {
            return true;
        }
        let owner = ident
            .catalog
            .owners
            .get(seq)
            .cloned()
            .unwrap_or_else(|| ident.bootstrap_user.clone());
        if ident.effective.contains(&owner) {
            return true;
        }
        ident.effective.iter().any(|g| {
            ident
                .catalog
                .sequence_grants
                .get(&(seq.to_string(), g.clone()))
                .is_some_and(|(have, go)| *go && (have & bits) == bits)
        })
    }

    fn stmt_grant_sequence(
        &self,
        cur: &mut Cursor,
        ident: &IdentitySnapshot,
        cancel: Option<&crate::sql::cancel::CancelToken>,
        revoke: bool,
        grant_option_for: bool,
    ) -> Result<QueryResult> {
        let mut bits = 0u8;
        loop {
            let w = match cur.peek_word().map(str::to_string) {
                Some(w) => w,
                None => return Err(parse_error("expected sequence privilege name")),
            };
            if w == "all" {
                cur.pos += 1;
                cur.eat_word("privileges");
                bits |= SEQ_PRIV_USAGE | SEQ_PRIV_SELECT | SEQ_PRIV_UPDATE;
            } else if w == "usage" {
                cur.pos += 1;
                bits |= SEQ_PRIV_USAGE;
            } else if w == "select" {
                cur.pos += 1;
                bits |= SEQ_PRIV_SELECT;
            } else if w == "update" {
                cur.pos += 1;
                bits |= SEQ_PRIV_UPDATE;
            } else {
                return Err(parse_error(format!("unknown sequence privilege {w:?}")));
            }
            if !cur.eat_sym(',') {
                break;
            }
        }
        if !cur.eat_word("on") {
            return Err(parse_error("expected ON in GRANT/REVOKE"));
        }
        cur.eat_word("sequence");
        let mut seqs: Vec<String> = Vec::new();
        loop {
            match cur.object_name() {
                Some(s) => seqs.push(s),
                None => return Err(parse_error("expected sequence name in GRANT/REVOKE ON")),
            }
            if !cur.eat_sym(',') {
                break;
            }
        }
        if revoke {
            if !cur.eat_word("from") {
                return Err(parse_error("expected FROM in REVOKE"));
            }
        } else if !cur.eat_word("to") {
            return Err(parse_error("expected TO in GRANT"));
        }
        let grantees = self.parse_grantees(cur)?;
        let mut with_grant_option = false;
        let mut cascade = false;
        if !revoke {
            if cur.eat_word("with") {
                if !cur.eat_word("grant") || !cur.eat_word("option") {
                    return Err(parse_error("expected GRANT OPTION after WITH"));
                }
                with_grant_option = true;
            }
        } else {
            cascade = cur.eat_word("cascade");
            if !cascade {
                cur.eat_word("restrict");
            }
        }
        Self::parse_granted_by(cur, ident)?;
        if !cur.at_end() {
            return Err(parse_error("unexpected trailing tokens in GRANT/REVOKE"));
        }
        for s in &seqs {
            if !ident.catalog.sequences.contains_key(s) {
                return Err(Error::TableNotFound(format!("sequence \"{s}\"")));
            }
            if !self.grantor_may_grant_sequence(ident, s, bits) {
                return Err(permission_denied(format!(
                    "permission denied for sequence {s}"
                )));
            }
        }
        for g in &grantees {
            if g != PUBLIC_GRANTEE && self.role_def(g).is_none() {
                return Err(Error::UndefinedRole(g.clone()));
            }
        }
        let executor = ident.current_user.clone();
        let bootstrap = ident.bootstrap_user.clone();
        let (cat, _guard) = self.mutate_catalog(|cat, _eng| {
            for s in &seqs {
                let owner = cat
                    .owners
                    .get(s)
                    .cloned()
                    .unwrap_or_else(|| bootstrap.clone());
                let executor_all = ident.superuser || ident.effective.contains(&owner);
                for g in &grantees {
                    if revoke {
                        cat.revoke_sequence_grant_cascade(
                            s,
                            g,
                            bits,
                            grant_option_for,
                            cascade,
                            executor_all,
                            &executor,
                        )?;
                    } else {
                        let entry = cat
                            .sequence_grants
                            .entry((s.clone(), g.clone()))
                            .or_insert((0, false));
                        entry.0 |= bits;
                        if with_grant_option {
                            entry.1 = true;
                        }
                        let rec = cat
                            .sequence_grant_grantors
                            .entry((s.clone(), g.clone(), executor.clone()))
                            .or_insert((0, false));
                        rec.0 |= bits;
                        if with_grant_option {
                            rec.1 = true;
                        }
                    }
                }
            }
            if revoke {
                cat.sequence_grants.retain(|_, (b, go)| *b != 0 || *go);
            }
            Ok(())
        })?;
        let tag = if revoke { "REVOKE" } else { "GRANT" };
        crate::sql::exec::commit_role_catalog(self, cat, tag, cancel)
    }

    /// `GRANT/REVOKE [EXECUTE|ALL [PRIVILEGES]] ON FUNCTION f[(types)][, ...]`
    /// (N7). Function ACLs are per overload; an unmanaged function
    /// keeps PostgreSQL's default PUBLIC EXECUTE.
    fn stmt_grant_function(
        &self,
        cur: &mut Cursor,
        ident: &IdentitySnapshot,
        cancel: Option<&crate::sql::cancel::CancelToken>,
        revoke: bool,
        grant_option_for: bool,
    ) -> Result<QueryResult> {
        loop {
            let w = cur
                .peek_word()
                .map(str::to_string)
                .ok_or_else(|| parse_error("expected function privilege name"))?;
            if w == "all" {
                cur.pos += 1;
                cur.eat_word("privileges");
            } else if w == "execute" {
                cur.pos += 1;
            } else {
                return Err(parse_error(format!("unknown function privilege {w:?}")));
            }
            if !cur.eat_sym(',') {
                break;
            }
        }
        if !cur.eat_word("on") {
            return Err(parse_error("expected ON in GRANT/REVOKE"));
        }
        if !(cur.eat_word("function") || cur.eat_word("procedure")) {
            return Err(parse_error("expected FUNCTION after ON"));
        }
        let mut funcs: Vec<crate::sql::udf::UserFunction> = Vec::new();
        loop {
            let name = cur
                .object_name()
                .ok_or_else(|| parse_error("expected function name in GRANT/REVOKE ON"))?;
            let mut sig_types: Option<String> = None;
            if cur.eat_sym('(') {
                let mut tys: Vec<String> = Vec::new();
                if !cur.eat_sym(')') {
                    loop {
                        let mut parts: Vec<String> = Vec::new();
                        loop {
                            match cur.peek() {
                                Some(Tok::Word(w)) => {
                                    parts.push(w.clone());
                                    cur.pos += 1;
                                }
                                Some(Tok::Ident(s)) => {
                                    parts.push(s.clone());
                                    cur.pos += 1;
                                }
                                Some(Tok::Sym(',')) | Some(Tok::Sym(')')) => break,
                                _ => return Err(parse_error("expected argument type list")),
                            }
                        }
                        if parts.is_empty() {
                            return Err(parse_error("expected argument type"));
                        }
                        let raw = parts.join(" ");
                        let canon = role_type_identity(&raw)
                            .ok_or_else(|| parse_error(format!("unknown argument type {raw:?}")))?;
                        tys.push(canon);
                        if !cur.eat_sym(',') {
                            break;
                        }
                    }
                    if !cur.eat_sym(')') {
                        return Err(parse_error("expected ) after function argument types"));
                    }
                }
                sig_types = Some(tys.join(","));
            }
            let overloads = self.user_functions_named(&name);
            let found = match &sig_types {
                Some(st) => overloads.into_iter().find(|f| f.signature_types() == *st),
                None => {
                    if overloads.len() == 1 {
                        overloads.into_iter().next()
                    } else if overloads.is_empty() {
                        None
                    } else {
                        return Err(Error::TypeError(format!(
                            "function name {name} is not unique (specify argument types)"
                        )));
                    }
                }
            };
            let f = found.ok_or_else(|| {
                Error::UndefinedFunction(format!(
                    "function {name}{} does not exist",
                    sig_types
                        .as_deref()
                        .map(|s| format!("({s})"))
                        .unwrap_or_default()
                ))
            })?;
            funcs.push(f);
            if !cur.eat_sym(',') {
                break;
            }
        }
        if revoke {
            if !cur.eat_word("from") {
                return Err(parse_error("expected FROM in REVOKE"));
            }
        } else if !cur.eat_word("to") {
            return Err(parse_error("expected TO in GRANT"));
        }
        let grantees = self.parse_grantees(cur)?;
        let mut with_grant_option = false;
        let mut cascade = false;
        if !revoke {
            if cur.eat_word("with") {
                if !cur.eat_word("grant") || !cur.eat_word("option") {
                    return Err(parse_error("expected GRANT OPTION after WITH"));
                }
                with_grant_option = true;
            }
        } else {
            cascade = cur.eat_word("cascade");
            if !cascade {
                cur.eat_word("restrict");
            }
        }
        Self::parse_granted_by(cur, ident)?;
        if !cur.at_end() {
            return Err(parse_error(
                "unexpected trailing tokens in GRANT/REVOKE ON FUNCTION",
            ));
        }
        for g in &grantees {
            if g != PUBLIC_GRANTEE && self.role_def(g).is_none() {
                return Err(Error::UndefinedRole(g.clone()));
            }
        }
        if self.enforcement_active(ident) && !ident.superuser {
            for f in &funcs {
                let acl_key = format!("func:{}({})", f.name, f.signature_types());
                let owner_key = format!("func:{}", f.name);
                let owner = ident
                    .catalog
                    .owners
                    .get(&owner_key)
                    .cloned()
                    .unwrap_or_else(|| ident.bootstrap_user.clone());
                let is_owner = ident.effective.contains(&owner);
                let has_go = ident.catalog.function_acl_managed.contains(&acl_key)
                    && ident.effective.iter().any(|g| {
                        ident
                            .catalog
                            .function_grants
                            .get(&(acl_key.clone(), g.clone()))
                            .copied()
                            .unwrap_or(false)
                    });
                if !is_owner && !has_go {
                    return Err(permission_denied(format!(
                        "permission denied for function {}",
                        f.name
                    )));
                }
            }
        }
        let _ = (cascade, grant_option_for);
        let (cat, _guard) = self.mutate_catalog(|cat, _eng| {
            for f in &funcs {
                let acl_key = format!("func:{}({})", f.name, f.signature_types());
                cat.function_acl_managed.insert(acl_key.clone());
                for g in &grantees {
                    if revoke {
                        if grant_option_for {
                            if let Some(go) =
                                cat.function_grants.get_mut(&(acl_key.clone(), g.clone()))
                            {
                                *go = false;
                            }
                        } else {
                            cat.function_grants.remove(&(acl_key.clone(), g.clone()));
                        }
                    } else {
                        let e = cat
                            .function_grants
                            .entry((acl_key.clone(), g.clone()))
                            .or_insert(false);
                        if with_grant_option {
                            *e = true;
                        }
                    }
                }
            }
            Ok(())
        })?;
        let tag = if revoke { "REVOKE" } else { "GRANT" };
        crate::sql::exec::commit_role_catalog(self, cat, tag, cancel)
    }

    fn stmt_create_sequence(
        &self,
        cur: &mut Cursor,
        ident: &IdentitySnapshot,
        cancel: Option<&crate::sql::cancel::CancelToken>,
    ) -> Result<QueryResult> {
        cur.eat_word("create");
        loop {
            if !(cur.eat_word("temporary")
                || cur.eat_word("temp")
                || cur.eat_word("unlogged")
                || cur.eat_word("global")
                || cur.eat_word("local"))
            {
                break;
            }
        }
        if !cur.eat_word("sequence") {
            return Err(parse_error("expected SEQUENCE after CREATE"));
        }
        let if_not_exists = if cur.eat_word("if") {
            if !cur.eat_word("not") || !cur.eat_word("exists") {
                return Err(parse_error(
                    "expected NOT EXISTS after IF in CREATE SEQUENCE",
                ));
            }
            true
        } else {
            false
        };
        let name = cur
            .object_name()
            .ok_or_else(|| parse_error("expected sequence name after CREATE SEQUENCE"))?;
        let mut start: i64 = 1;
        let mut increment: i64 = 1;
        while let Some(w) = cur.peek_word().map(str::to_string) {
            match w.as_str() {
                "start" => {
                    cur.pos += 1;
                    cur.eat_word("with");
                    match cur.next() {
                        Some(Tok::Word(n)) => {
                            start = n
                                .parse()
                                .map_err(|_| parse_error("expected integer START"))?
                        }
                        _ => return Err(parse_error("expected integer START")),
                    }
                }
                "increment" => {
                    cur.pos += 1;
                    cur.eat_word("by");
                    match cur.next() {
                        Some(Tok::Word(n)) => {
                            increment = n
                                .parse()
                                .map_err(|_| parse_error("expected integer INCREMENT"))?
                        }
                        _ => return Err(parse_error("expected integer INCREMENT")),
                    }
                }
                "minvalue" | "maxvalue" | "cache" => {
                    cur.pos += 1;
                    let _ = cur.next();
                }
                "no" => {
                    cur.pos += 1;
                    let _ = cur.ident();
                }
                "cycle" | "nocycle" => {
                    cur.pos += 1;
                }
                "as" => {
                    cur.pos += 1;
                    let _ = cur.ident();
                }
                "owned" => {
                    // OWNED BY NONE|table.column: consume the rest.
                    cur.pos += 1;
                    cur.eat_word("by");
                    let _ = cur.object_name();
                    if cur.eat_sym('.') {
                        let _ = cur.ident();
                    }
                }
                _ => break,
            }
        }
        if !cur.at_end() {
            return Err(parse_error("unexpected tokens in CREATE SEQUENCE"));
        }
        if increment == 0 {
            return Err(Error::InvalidParameterValue(
                "INCREMENT must not be zero".to_string(),
            ));
        }
        if self.role_def(&name).is_some() && ident.catalog.sequences.contains_key(&name) {
            if if_not_exists {
                return command("CREATE SEQUENCE");
            }
            return Err(Error::DuplicateObject(format!(
                "sequence \"{name}\" already exists"
            )));
        }
        if ident.catalog.sequences.contains_key(&name) {
            if if_not_exists {
                return command("CREATE SEQUENCE");
            }
            return Err(Error::DuplicateObject(format!(
                "sequence \"{name}\" already exists"
            )));
        }
        if self.table_exists(&name) {
            return Err(Error::DuplicateObject(format!("\"{name}\" already exists")));
        }
        let id = crate::types::stable_table_id(&name);
        let owner = ident.current_user.clone();
        let def = SequenceDef {
            id,
            name: name.clone(),
            start,
            increment,
        };
        // Seed the allocator before commit so the pending SeqSetVal
        // drains into the same WAL batch (replicated modes).
        if start >= 1 {
            let _ = self
                .sequences()
                .set_value(id, start, false, crate::types::ColumnType::Long);
        }
        let (cat, _guard) = self.mutate_catalog(|cat, _eng| {
            cat.sequences.insert(def.name.clone(), def);
            cat.owners.insert(name.clone(), owner.clone());
            Ok(())
        })?;
        crate::sql::exec::commit_role_catalog(self, cat, "CREATE SEQUENCE", cancel)
    }

    fn stmt_drop_sequence(
        &self,
        cur: &mut Cursor,
        ident: &IdentitySnapshot,
        cancel: Option<&crate::sql::cancel::CancelToken>,
    ) -> Result<QueryResult> {
        cur.eat_word("drop");
        loop {
            if !(cur.eat_word("temporary")
                || cur.eat_word("temp")
                || cur.eat_word("unlogged")
                || cur.eat_word("global")
                || cur.eat_word("local"))
            {
                break;
            }
        }
        if !cur.eat_word("sequence") {
            return Err(parse_error("expected SEQUENCE after DROP"));
        }
        let if_exists = if cur.eat_word("if") {
            if !cur.eat_word("exists") {
                return Err(parse_error("expected EXISTS after IF in DROP SEQUENCE"));
            }
            true
        } else {
            false
        };
        let mut names = Vec::new();
        loop {
            match cur.object_name() {
                Some(n) => names.push(n),
                None => return Err(parse_error("expected sequence name in DROP SEQUENCE")),
            }
            if !cur.eat_sym(',') {
                break;
            }
        }
        let mut cascade = false;
        if cur.eat_word("cascade") {
            cascade = true;
        } else {
            cur.eat_word("restrict");
        }
        let _ = cascade;
        if !cur.at_end() {
            return Err(parse_error("unexpected tokens in DROP SEQUENCE"));
        }
        for n in &names {
            if !ident.catalog.sequences.contains_key(n) {
                if if_exists {
                    continue;
                }
                return Err(Error::TableNotFound(format!("sequence \"{n}\"")));
            }
            self.require_owner(ident, n, n)?;
        }
        let (cat, _guard) = self.mutate_catalog(|cat, _eng| {
            for n in &names {
                cat.sequences.remove(n);
                cat.owners.remove(n);
                cat.sequence_grants.retain(|(s, _), _| s != n);
                cat.sequence_grant_grantors.retain(|(s, _, _), _| s != n);
            }
            Ok(())
        })?;
        crate::sql::exec::commit_role_catalog(self, cat, "DROP SEQUENCE", cancel)
    }

    fn stmt_alter_default_privileges(
        &self,
        cur: &mut Cursor,
        ident: &IdentitySnapshot,
        cancel: Option<&crate::sql::cancel::CancelToken>,
    ) -> Result<QueryResult> {
        cur.eat_word("alter");
        cur.eat_word("default");
        cur.eat_word("privileges");
        let mut for_role: Option<String> = None;
        if cur.eat_word("for") {
            if !cur.eat_word("role") {
                return Err(parse_error(
                    "expected ROLE after FOR in ALTER DEFAULT PRIVILEGES",
                ));
            }
            for_role = Some(
                cur.ident()
                    .ok_or_else(|| parse_error("expected role name after FOR ROLE"))?,
            );
        }
        if cur.eat_word("in") {
            if !cur.eat_word("schema") {
                return Err(parse_error("expected SCHEMA after IN"));
            }
            let schema = cur
                .ident()
                .ok_or_else(|| parse_error("expected schema name"))?;
            if schema != "public" {
                return Err(parse_error(format!(
                    "unsupported schema {schema:?} (only public)"
                )));
            }
        }
        let revoke = cur.eat_word("revoke");
        if !revoke && !cur.eat_word("grant") {
            return Err(parse_error(
                "expected GRANT or REVOKE in ALTER DEFAULT PRIVILEGES",
            ));
        }
        let specs = self.parse_privilege_list(cur)?;
        let bits: u8 = specs.iter().fold(0u8, |acc, (b, _)| acc | *b);
        if !cur.eat_word("on") {
            return Err(parse_error("expected ON in ALTER DEFAULT PRIVILEGES"));
        }
        cur.eat_word("tables");
        if !cur.eat_word("to") && !cur.eat_word("from") {
            return Err(parse_error("expected TO/FROM in ALTER DEFAULT PRIVILEGES"));
        }
        let grantees = self.parse_grantees(cur)?;
        let mut with_grant_option = false;
        if cur.eat_word("with") {
            let _ = cur.eat_word("grant");
            let _ = cur.eat_word("option");
            with_grant_option = true;
        }
        let _ = with_grant_option; // stored grant option not tracked for defaults (documented)
        if !cur.at_end() {
            return Err(parse_error(
                "unexpected trailing tokens in ALTER DEFAULT PRIVILEGES",
            ));
        }
        let creator = match &for_role {
            Some(r) => {
                if self.enforcement_active(ident)
                    && !ident.superuser
                    && r != &ident.current_user
                    && !ident.catalog.is_member_of(&ident.current_user, r)
                {
                    return Err(permission_denied(
                        "must be superuser to alter default privileges for another role",
                    ));
                }
                r.clone()
            }
            None => ident.current_user.clone(),
        };
        if self.role_def(&creator).is_none() && creator != ident.bootstrap_user {
            return Err(Error::UndefinedRole(creator.clone()));
        }
        for g in &grantees {
            if g != PUBLIC_GRANTEE && self.role_def(g).is_none() {
                return Err(Error::UndefinedRole(g.clone()));
            }
        }
        let (cat, _guard) = self.mutate_catalog(|cat, _eng| {
            for g in &grantees {
                let entry = cat
                    .default_privs
                    .entry((creator.clone(), g.clone()))
                    .or_insert(0);
                if revoke {
                    *entry &= !bits;
                } else {
                    *entry |= bits;
                }
            }
            cat.default_privs.retain(|_, b| *b != 0);
            Ok(())
        })?;
        crate::sql::exec::commit_role_catalog(self, cat, "ALTER DEFAULT PRIVILEGES", cancel)
    }
}

// ---------------------------------------------------------------------------
// Plan-level enforcement
// ---------------------------------------------------------------------------

use crate::sql::plan::{LogicalPlan, QueryPlan, SourcePlan};

fn collect_source_tables(
    source: &SourcePlan,
    tables: &mut Vec<String>,
    qualifiers: &mut HashMap<String, String>,
) {
    match source {
        SourcePlan::Table { name, alias, .. } => {
            if !tables.contains(name) {
                tables.push(name.clone());
            }
            qualifiers.insert(name.clone(), name.clone());
            if let Some(a) = alias {
                qualifiers.insert(a.clone(), name.clone());
            }
        }
        SourcePlan::Derived {
            query,
            qualifier,
            view,
            ..
        } => {
            if let Some(v) = view {
                // R4-6: a view is checked via its own ACL; the inner
                // defining query is checked separately with the view
                // owner's rights in `check_query_view_owners`.
                if !tables.contains(v) {
                    tables.push(v.clone());
                }
            } else {
                collect_query_tables(query, tables, qualifiers);
            }
            if !qualifier.is_empty() {
                // Derived columns have no single underlying table;
                // map the qualifier to nothing (column checks fall
                // back to table-level on the inner tables).
                qualifiers.insert(qualifier.clone(), String::new());
            }
        }
        SourcePlan::CteRef {
            query, name, alias, ..
        } => {
            collect_query_tables(query, tables, qualifiers);
            qualifiers.insert(name.clone(), String::new());
            if let Some(a) = alias {
                qualifiers.insert(a.clone(), String::new());
            }
        }
        SourcePlan::Join { left, right, .. } => {
            collect_source_tables(left, tables, qualifiers);
            collect_source_tables(right, tables, qualifiers);
        }
    }
}

fn collect_query_tables(
    query: &QueryPlan,
    tables: &mut Vec<String>,
    qualifiers: &mut HashMap<String, String>,
) {
    match query {
        QueryPlan::Select(sel) => {
            if let Some(t) = &sel.table {
                if !tables.contains(t) {
                    tables.push(t.clone());
                }
                qualifiers.insert(t.clone(), t.clone());
            }
            if let Some(src) = &sel.source {
                collect_source_tables(src, tables, qualifiers);
            }
            // Subqueries embedded in expressions/aggregates/windows.
            let mut subs: Vec<QueryPlan> = Vec::new();
            let walk_expr = |e: &crate::sql::expr::Expr, subs: &mut Vec<QueryPlan>| {
                collect_subqueries(e, subs);
            };
            for p in &sel.projection {
                walk_expr(&p.expr, &mut subs);
            }
            if let Some(e) = &sel.where_expr {
                walk_expr(e, &mut subs);
            }
            for e in &sel.group_by {
                walk_expr(e, &mut subs);
            }
            if let Some(e) = &sel.having {
                walk_expr(e, &mut subs);
            }
            for o in &sel.order_by {
                walk_expr(&o.expr, &mut subs);
            }
            for a in &sel.aggregates {
                if let Some(e) = &a.arg {
                    walk_expr(e, &mut subs);
                }
                for e in &a.extra_args {
                    walk_expr(e, &mut subs);
                }
                for o in &a.order_by {
                    walk_expr(&o.expr, &mut subs);
                }
            }
            for w in &sel.windows {
                if let Some(e) = &w.arg {
                    walk_expr(e, &mut subs);
                }
                if let Some(e) = &w.default {
                    walk_expr(e, &mut subs);
                }
                for e in &w.partition_by {
                    walk_expr(e, &mut subs);
                }
                for o in &w.order_by {
                    walk_expr(&o.expr, &mut subs);
                }
            }
            for s in subs {
                collect_query_tables(&s, tables, qualifiers);
            }
        }
        QueryPlan::Union(u) => {
            collect_query_tables(&u.left, tables, qualifiers);
            collect_query_tables(&u.right, tables, qualifiers);
        }
        QueryPlan::SetOp(s) => {
            collect_query_tables(&s.left, tables, qualifiers);
            collect_query_tables(&s.right, tables, qualifiers);
        }
    }
}

/// Collect every expanded view (name, defining query) reachable from
/// `query`, without descending into a view's defining query (the
/// owner-rights check recurses on that query itself).
fn collect_view_expansions(query: &QueryPlan, out: &mut Vec<(String, QueryPlan)>) {
    fn from_source(s: &SourcePlan, out: &mut Vec<(String, QueryPlan)>) {
        match s {
            SourcePlan::Derived { view, query, .. } => {
                if let Some(v) = view {
                    out.push((v.clone(), (**query).clone()));
                } else {
                    collect_view_expansions(query, out);
                }
            }
            SourcePlan::CteRef { query, .. } => collect_view_expansions(query, out),
            SourcePlan::Join { left, right, .. } => {
                from_source(left, out);
                from_source(right, out);
            }
            SourcePlan::Table { .. } => {}
        }
    }
    match query {
        QueryPlan::Select(sel) => {
            if let Some(src) = &sel.source {
                from_source(src, out);
            }
            let mut subs: Vec<QueryPlan> = Vec::new();
            let walk_expr = |e: &crate::sql::expr::Expr, subs: &mut Vec<QueryPlan>| {
                collect_subqueries(e, subs);
            };
            for p in &sel.projection {
                walk_expr(&p.expr, &mut subs);
            }
            if let Some(e) = &sel.where_expr {
                walk_expr(e, &mut subs);
            }
            for e in &sel.group_by {
                walk_expr(e, &mut subs);
            }
            if let Some(e) = &sel.having {
                walk_expr(e, &mut subs);
            }
            for o in &sel.order_by {
                walk_expr(&o.expr, &mut subs);
            }
            for a in &sel.aggregates {
                if let Some(e) = &a.arg {
                    walk_expr(e, &mut subs);
                }
                for e in &a.extra_args {
                    walk_expr(e, &mut subs);
                }
                for o in &a.order_by {
                    walk_expr(&o.expr, &mut subs);
                }
            }
            for w in &sel.windows {
                if let Some(e) = &w.arg {
                    walk_expr(e, &mut subs);
                }
                if let Some(e) = &w.default {
                    walk_expr(e, &mut subs);
                }
                for e in &w.partition_by {
                    walk_expr(e, &mut subs);
                }
                for o in &w.order_by {
                    walk_expr(&o.expr, &mut subs);
                }
            }
            for sub in subs {
                collect_view_expansions(&sub, out);
            }
        }
        QueryPlan::Union(u) => {
            collect_view_expansions(&u.left, out);
            collect_view_expansions(&u.right, out);
        }
        QueryPlan::SetOp(s) => {
            collect_view_expansions(&s.left, out);
            collect_view_expansions(&s.right, out);
        }
    }
}

fn collect_subqueries(expr: &crate::sql::expr::Expr, out: &mut Vec<QueryPlan>) {
    use crate::sql::expr::Expr;
    let mut stack: Vec<&Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            Expr::ScalarSubquery { plan, .. } => out.push((**plan).clone()),
            Expr::Exists { plan, .. } => out.push((**plan).clone()),
            Expr::InSubquery { expr, plan, .. } => {
                out.push((**plan).clone());
                stack.push(expr);
            }
            Expr::AnyAllSubquery { expr, plan, .. } => {
                out.push((**plan).clone());
                stack.push(expr);
            }
            Expr::Literal(_)
            | Expr::Default
            | Expr::Column { .. }
            | Expr::Window { .. }
            | Expr::Aggregate { .. } => {}
            Expr::Unary { expr, .. } => stack.push(expr),
            Expr::Binary { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::IsNull { expr, .. } => stack.push(expr),
            Expr::InList { expr, list, .. } => {
                stack.push(expr);
                for x in list {
                    stack.push(x);
                }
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
                for (cond, res) in whens {
                    stack.push(cond);
                    stack.push(res);
                }
                if let Some(x) = else_result {
                    stack.push(x);
                }
            }
            Expr::Cast { expr, .. } => stack.push(expr),
            Expr::Function { args, .. } => {
                for a in args {
                    stack.push(a);
                }
            }
            Expr::Extract { expr, .. } => stack.push(expr),
            Expr::IsDistinctFrom { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::StrictNull { args, body, .. } => {
                for a in args {
                    stack.push(a);
                }
                stack.push(body);
            }
        }
    }
}

/// Referenced column names per table for a query (best effort; used
/// for column-level SELECT grants).
fn referenced_columns_by_table(query: &QueryPlan) -> HashMap<String, Vec<String>> {
    let mut out: HashMap<String, Vec<String>> = HashMap::new();
    fn visit(q: &QueryPlan, out: &mut HashMap<String, Vec<String>>) {
        match q {
            QueryPlan::Select(sel) => {
                // Single-table fast path.
                if let Some(t) = &sel.table {
                    if sel.source.is_none() {
                        let cols: Vec<String> = sel
                            .referenced_columns
                            .iter()
                            .filter_map(|&i| sel.schema.get(i).map(|c| c.name.clone()))
                            .collect();
                        out.entry(t.clone()).or_default().extend(cols);
                    }
                }
                if let Some(src) = &sel.source {
                    let mut tables = Vec::new();
                    let mut quals: HashMap<String, String> = HashMap::new();
                    collect_source_tables(src, &mut tables, &mut quals);
                    for &idx in &sel.referenced_columns {
                        let Some(col) = sel.columns.get(idx) else {
                            continue;
                        };
                        let table = match &col.underlying {
                            Some(u) => Some(u.clone()),
                            None => quals.get(&col.qualifier).cloned(),
                        };
                        if let Some(t) = table {
                            if !t.is_empty() {
                                out.entry(t).or_default().push(col.name.clone());
                            }
                        }
                    }
                }
                // Inner derived/cte queries contribute their own.
                fn visit_source(s: &SourcePlan, out: &mut HashMap<String, Vec<String>>) {
                    match s {
                        SourcePlan::Derived { query, view, .. } => {
                            if view.is_none() {
                                visit(query, out);
                            }
                        }
                        SourcePlan::CteRef { query, .. } => visit(query, out),
                        SourcePlan::Join { left, right, .. } => {
                            visit_source(left, out);
                            visit_source(right, out);
                        }
                        SourcePlan::Table { .. } => {}
                    }
                }
                if let Some(src) = &sel.source {
                    visit_source(src, out);
                }
            }
            QueryPlan::Union(u) => {
                visit(&u.left, out);
                visit(&u.right, out);
            }
            QueryPlan::SetOp(s) => {
                visit(&s.left, out);
                visit(&s.right, out);
            }
        }
    }
    visit(query, &mut out);
    out
}

const SYSTEM_TABLES: &[&str] = &[
    "pg_class",
    "pg_attribute",
    "pg_type",
    "pg_namespace",
    "pg_proc",
    "pg_index",
    "pg_constraint",
    "pg_database",
    "pg_settings",
    "pg_roles",
    "pg_user",
    "pg_views",
    "pg_tables",
    "pg_matviews",
    "pg_sequences",
    "information_schema_tables",
];

impl crate::Engine {
    /// Virtual catalog tables are sequence-free and readable by any
    /// login role; row-level masking in the catalog builders hides
    /// secrets from non-superusers. N3: match only the exact virtual
    /// catalog names (never a `pg_` prefix), and do not exempt a real
    /// user table or view that shadows such a name.
    fn is_system_table(&self, name: &str) -> bool {
        let lower = name.to_ascii_lowercase();
        if self.view_exists(&lower) {
            return false;
        }
        if let Ok(handle) = self.lookup_table(&lower) {
            // Virtual catalog handles carry table_id 0; user tables get
            // a stable non-zero id and therefore shadow the catalog.
            if handle.table_id() != 0 {
                return false;
            }
        }
        SYSTEM_TABLES.contains(&lower.as_str())
            || crate::sql::pg_compat::is_virtual_name(lower.as_str())
    }

    fn check_query_select(&self, ident: &IdentitySnapshot, query: &QueryPlan) -> Result<()> {
        let mut tables: Vec<String> = Vec::new();
        let mut quals: HashMap<String, String> = HashMap::new();
        collect_query_tables(query, &mut tables, &mut quals);
        let cols_by_table = referenced_columns_by_table(query);
        for t in &tables {
            if self.is_system_table(t) {
                // S5/N6: password-verifier catalogs are superuser-only;
                // other system views stay world-readable (masked where
                // needed, e.g. pg_roles returns masked verifiers).
                if t.eq_ignore_ascii_case("pg_authid") {
                    self.require_superuser(ident, "select from pg_authid")?;
                } else if t.eq_ignore_ascii_case("pg_shadow") {
                    self.require_superuser(ident, "select from pg_shadow")?;
                }
                continue;
            }
            // TVFs/functions-as-sources are not real tables; the
            // planner already resolved them, and real tables behind
            // them appear as their own sources. Unknown names are
            // left to the planner/executor errors.
            if !self.table_exists(t) && !self.view_exists(t) {
                continue;
            }
            let cols = cols_by_table.get(t);
            match cols {
                Some(c) if !c.is_empty() => {
                    self.require_table_priv(ident, t, PRIV_SELECT, Some(c))?;
                }
                _ => {
                    self.require_table_priv(ident, t, PRIV_SELECT, None)?;
                }
            }
        }
        // R4-6: evaluating any expanded view's defining query uses the
        // view owner's privileges (PostgreSQL view semantics).
        self.check_query_view_owners(query)?;
        // N4: SELECT ... FOR UPDATE/SHARE takes row locks and needs
        // UPDATE on the locked table(s).
        self.check_query_locks(ident, query)
    }

    /// Identity snapshot for a view owner: the owner's own role
    /// attributes plus memberships (bootstrap virtual superuser when
    /// the owner is the bootstrap user and has no catalog row).
    fn identity_for_owner(&self, owner: &str) -> IdentitySnapshot {
        let cat = self.roles_snapshot_arc();
        let bootstrap = self.bootstrap_user_name();
        let (mut effective, mut superuser) = cat.effective_set(owner);
        if owner == bootstrap && !cat.roles.contains_key(owner) {
            effective.insert(owner.to_string());
            superuser = true;
        }
        IdentitySnapshot {
            session_user: owner.to_string(),
            current_user: owner.to_string(),
            effective,
            superuser,
            catalog: cat,
            bootstrap_user: bootstrap,
            registered: true,
        }
    }

    fn check_query_view_owners(&self, query: &QueryPlan) -> Result<()> {
        let mut views: Vec<(String, QueryPlan)> = Vec::new();
        collect_view_expansions(query, &mut views);
        for (view, inner) in views {
            let owner = self.object_owner(&view);
            let owner_ident = self.identity_for_owner(&owner);
            self.check_query_select(&owner_ident, &inner)?;
        }
        Ok(())
    }

    fn check_source_locks(&self, ident: &IdentitySnapshot, source: &SourcePlan) -> Result<()> {
        match source {
            SourcePlan::Derived { query, .. } => self.check_query_locks(ident, query),
            SourcePlan::CteRef { query, .. } => self.check_query_locks(ident, query),
            SourcePlan::Join { left, right, .. } => {
                self.check_source_locks(ident, left)?;
                self.check_source_locks(ident, right)
            }
            SourcePlan::Table { .. } => Ok(()),
        }
    }

    fn check_expr_locks(
        &self,
        ident: &IdentitySnapshot,
        expr: &crate::sql::expr::Expr,
    ) -> Result<()> {
        let mut subs = Vec::new();
        collect_subqueries(expr, &mut subs);
        for q in &subs {
            self.check_query_locks(ident, q)?;
        }
        Ok(())
    }

    fn check_query_locks(&self, ident: &IdentitySnapshot, query: &QueryPlan) -> Result<()> {
        match query {
            QueryPlan::Select(sel) => {
                if !sel.locks.is_empty() {
                    let mut tables: Vec<String> = Vec::new();
                    let mut quals: HashMap<String, String> = HashMap::new();
                    if let Some(t) = &sel.table {
                        if !tables.contains(t) {
                            tables.push(t.clone());
                        }
                        quals.insert(t.clone(), t.clone());
                    }
                    if let Some(src) = &sel.source {
                        collect_source_tables(src, &mut tables, &mut quals);
                    }
                    let mut targets: Vec<String> = Vec::new();
                    for lock in &sel.locks {
                        if let Some(of) = &lock.of {
                            let table = quals
                                .get(of)
                                .cloned()
                                .or_else(|| {
                                    tables.iter().find(|t| t.eq_ignore_ascii_case(of)).cloned()
                                })
                                .unwrap_or_else(|| of.clone());
                            if !targets.contains(&table) {
                                targets.push(table);
                            }
                        }
                    }
                    if targets.is_empty() {
                        targets = tables;
                    }
                    for t in targets {
                        if self.is_system_table(&t) {
                            continue;
                        }
                        if !self.table_exists(&t) && !self.view_exists(&t) {
                            continue;
                        }
                        self.require_table_priv(ident, &t, PRIV_UPDATE, None)?;
                    }
                }
                if let Some(src) = &sel.source {
                    self.check_source_locks(ident, src)?;
                }
                for p in &sel.projection {
                    self.check_expr_locks(ident, &p.expr)?;
                }
                if let Some(e) = &sel.where_expr {
                    self.check_expr_locks(ident, e)?;
                }
                if let Some(e) = &sel.having {
                    self.check_expr_locks(ident, e)?;
                }
                for o in &sel.order_by {
                    self.check_expr_locks(ident, &o.expr)?;
                }
                Ok(())
            }
            QueryPlan::Union(u) => {
                self.check_query_locks(ident, &u.left)?;
                self.check_query_locks(ident, &u.right)
            }
            QueryPlan::SetOp(s) => {
                self.check_query_locks(ident, &s.left)?;
                self.check_query_locks(ident, &s.right)
            }
        }
    }

    fn check_sql_tables_select(&self, ident: &IdentitySnapshot, sql: &str) -> Result<()> {
        for t in extract_from_tables(sql) {
            if self.is_system_table(&t) {
                if t.eq_ignore_ascii_case("pg_authid") {
                    self.require_superuser(ident, "select from pg_authid")?;
                } else if t.eq_ignore_ascii_case("pg_shadow") {
                    self.require_superuser(ident, "select from pg_shadow")?;
                }
                continue;
            }
            if !self.table_exists(&t) && !self.view_exists(&t) {
                continue;
            }
            self.require_table_priv(ident, &t, PRIV_SELECT, None)?;
        }
        Ok(())
    }

    fn check_returning(
        &self,
        ident: &IdentitySnapshot,
        table: &str,
        returning: &[crate::sql::plan::ProjectionItem],
    ) -> Result<()> {
        if returning.is_empty() {
            return Ok(());
        }
        // Column indexes in RETURNING expressions refer to the target
        // schema; collect them best-effort.
        let mut cols: Vec<String> = Vec::new();
        if let Ok(handle) = self.lookup_table(table) {
            let schema = handle.schema();
            for item in returning {
                let mut subs = Vec::new();
                collect_subqueries(&item.expr, &mut subs);
                collect_column_refs(&item.expr, &mut cols, schema);
            }
        }
        self.require_table_priv(ident, table, PRIV_SELECT, Some(&cols))
    }

    /// Plan-level authorization. Runs after planning, before any
    /// execution (and before explicit-transaction staging): every
    /// path — simple/extended protocol, COPY frontends that route
    /// through the engine, INSERT..SELECT, UPDATE..FROM,
    /// DELETE..USING, joins, subqueries, CTEs, views (invoker
    /// semantics: the expanded defining query is checked as the
    /// caller), UDF bodies (inlined at plan time, so their tables
    /// are checked as the caller) — funnels through here.
    pub(crate) fn check_plan_privileges(&self, plan: &LogicalPlan) -> Result<()> {
        let ident = self.session_identity_for(None);
        self.check_plan_privileges_for(&ident, plan)
    }

    /// Plan-privilege check for an explicit wire session (COPY /
    /// subscription frontends plan + execute outside the engine's
    /// thread-local session, previously bypassing S1 checks).
    pub fn check_plan_privileges_for_session(&self, sid: u64, plan: &LogicalPlan) -> Result<()> {
        let ident = self.identity_for_session(sid);
        self.check_plan_privileges_for(&ident, plan)
    }

    fn check_plan_privileges_for(
        &self,
        ident: &IdentitySnapshot,
        plan: &LogicalPlan,
    ) -> Result<()> {
        if !self.enforcement_active(ident) {
            return Ok(());
        }
        let ident = ident.clone();
        match plan {
            LogicalPlan::Create { .. } => Ok(()),
            // An index belongs to its table: only the table owner (or a
            // superuser) may create or drop one (PostgreSQL rule).
            LogicalPlan::CreateIndex { def, .. } => {
                self.require_owner(&ident, &def.table, &def.table)
            }
            LogicalPlan::DropIndex { names, .. } => {
                for n in names {
                    let table = self
                        .indexes
                        .read()
                        .unwrap_or_else(|p| p.into_inner())
                        .get(n)
                        .map(|i| i.def.table.clone());
                    if let Some(table) = table {
                        self.require_owner(&ident, &table, &table)?;
                    }
                }
                Ok(())
            }
            LogicalPlan::CreateTableAs { query, .. } => self.check_query_select(&ident, query),
            LogicalPlan::Truncate { tables, .. } => {
                for t in tables {
                    self.require_table_priv(&ident, t, PRIV_TRUNCATE, None)?;
                }
                Ok(())
            }
            LogicalPlan::CreateView {
                name,
                query_sql,
                or_replace,
            } => {
                if *or_replace && self.view_exists(name) {
                    self.require_owner(&ident, name, name)?;
                }
                self.check_sql_tables_select(&ident, query_sql)
            }
            LogicalPlan::DropView { names, .. } => {
                for n in names {
                    if self.view_exists(n) {
                        self.require_owner(&ident, n, n)?;
                    }
                }
                Ok(())
            }
            LogicalPlan::CreateFunction { func, or_replace } => {
                let key = format!("func:{}", func.name);
                if *or_replace
                    && self
                        .user_function_by_signature(&func.name, &func.arg_types())
                        .is_some()
                {
                    self.require_owner(&ident, &key, &func.name)?;
                }
                Ok(())
            }
            LogicalPlan::DropFunction { targets, .. } => {
                for (name, arg_types) in targets {
                    let exists = match arg_types {
                        Some(tys) => self.user_function_by_signature(name, tys).is_some(),
                        None => !self.user_functions_named(name).is_empty(),
                    };
                    if exists {
                        self.require_owner(&ident, &format!("func:{name}"), name)?;
                    }
                }
                Ok(())
            }
            LogicalPlan::UpdateFrom {
                table,
                source_table,
                assignments,
                where_expr,
                returning,
            } => {
                let schema = self
                    .lookup_table(table)
                    .map(|h| h.schema().to_vec())
                    .unwrap_or_default();
                let assigned: Vec<String> = assignments
                    .iter()
                    .filter_map(|(i, _)| schema.get(*i).map(|c| c.name.clone()))
                    .collect();
                if !Self::snapshot_has_table_priv(&ident, table, PRIV_UPDATE, Some(&assigned)) {
                    return Err(denied_table(table));
                }
                // Combined-scope expressions: target columns are the
                // leading `0..schema.len()` indexes.
                let mut refs = std::collections::BTreeSet::new();
                for (_, expr) in assignments {
                    expr.collect_columns(&mut refs);
                }
                if let Some(e) = where_expr {
                    e.collect_columns(&mut refs);
                }
                let read: Vec<String> = refs
                    .into_iter()
                    .filter(|&i| i < schema.len())
                    .filter_map(|i| schema.get(i).map(|c| c.name.clone()))
                    .collect();
                if !read.is_empty()
                    && !Self::snapshot_has_table_priv(&ident, table, PRIV_SELECT, Some(&read))
                {
                    return Err(denied_table(table));
                }
                if !self.is_system_table(source_table) {
                    self.require_table_priv(&ident, source_table, PRIV_SELECT, None)?;
                }
                self.check_returning(&ident, table, returning)
            }
            LogicalPlan::DeleteUsing {
                table,
                source_table,
                where_expr,
                returning,
            } => {
                self.require_table_priv(&ident, table, PRIV_DELETE, None)?;
                if let Some(e) = where_expr {
                    let schema = self
                        .lookup_table(table)
                        .map(|h| h.schema().to_vec())
                        .unwrap_or_default();
                    let mut refs = std::collections::BTreeSet::new();
                    e.collect_columns(&mut refs);
                    let read: Vec<String> = refs
                        .into_iter()
                        .filter(|&i| i < schema.len())
                        .filter_map(|i| schema.get(i).map(|c| c.name.clone()))
                        .collect();
                    if !read.is_empty()
                        && !Self::snapshot_has_table_priv(&ident, table, PRIV_SELECT, Some(&read))
                    {
                        return Err(denied_table(table));
                    }
                }
                if !self.is_system_table(source_table) {
                    self.require_table_priv(&ident, source_table, PRIV_SELECT, None)?;
                }
                self.check_returning(&ident, table, returning)
            }
            LogicalPlan::Seal { table, .. } | LogicalPlan::Compress { table, .. } => {
                self.require_owner(&ident, table, table)
            }
            LogicalPlan::Vacuum { tables, .. } => {
                if tables.is_empty() {
                    return self.require_superuser(&ident, "vacuum all tables");
                }
                for t in tables {
                    self.require_owner(&ident, t, t)?;
                }
                Ok(())
            }
            LogicalPlan::Drop { names, .. } => {
                for n in names {
                    if self.table_exists(n) {
                        self.require_owner(&ident, n, n)?;
                    }
                }
                Ok(())
            }
            LogicalPlan::Insert(insert) => {
                // N8: honour column-level INSERT grants for an explicit
                // target column list; a bare INSERT touches all columns
                // and still needs a table-level grant.
                self.require_table_priv(
                    &ident,
                    &insert.table,
                    PRIV_INSERT,
                    insert.target_columns.as_deref(),
                )?;
                if let crate::sql::plan::InsertSource::Query(q) = &insert.source {
                    self.check_query_select(&ident, q)?;
                }
                if let Some(oc) = &insert.on_conflict {
                    if matches!(
                        oc.action,
                        crate::sql::plan::OnConflictActionPlan::DoUpdate { .. }
                    ) {
                        self.require_table_priv(&ident, &insert.table, PRIV_UPDATE, None)?;
                    }
                }
                self.check_returning(&ident, &insert.table, &insert.returning)
            }
            LogicalPlan::Delete {
                table,
                referenced_cols,
                returning,
                ..
            } => {
                self.require_table_priv(&ident, table, PRIV_DELETE, None)?;
                // PostgreSQL: DELETE ... WHERE reads the predicate columns
                // and therefore requires SELECT on them (a DELETE-only
                // grant must not become a row predicate oracle).
                if !referenced_cols.is_empty() {
                    let schema = self
                        .lookup_table(table)
                        .map(|h| h.schema().to_vec())
                        .unwrap_or_default();
                    let read: Vec<String> = referenced_cols
                        .iter()
                        .filter_map(|&i| schema.get(i).map(|c| c.name.clone()))
                        .collect();
                    if !read.is_empty()
                        && !Self::snapshot_has_table_priv(&ident, table, PRIV_SELECT, Some(&read))
                    {
                        return Err(denied_table(table));
                    }
                }
                self.check_returning(&ident, table, returning)
            }
            LogicalPlan::Update {
                table,
                assignments,
                referenced_cols,
                returning,
                ..
            } => {
                // UPDATE privilege: table-level, or column-level on
                // every assigned column (plus SELECT on read columns).
                let schema = self
                    .lookup_table(table)
                    .map(|h| h.schema().to_vec())
                    .unwrap_or_default();
                let assigned: Vec<String> = assignments
                    .iter()
                    .filter_map(|(i, _)| schema.get(*i).map(|c| c.name.clone()))
                    .collect();
                let read: Vec<String> = referenced_cols
                    .iter()
                    .filter_map(|&i| schema.get(i).map(|c| c.name.clone()))
                    .collect();
                if Self::snapshot_has_table_priv(&ident, table, PRIV_UPDATE, Some(&assigned)) {
                    // Assigned-column check passed (table or column
                    // grants); reads still need SELECT coverage.
                    let read_ok = read.is_empty()
                        || Self::snapshot_has_table_priv(&ident, table, PRIV_SELECT, Some(&read));
                    if !read_ok {
                        return Err(denied_table(table));
                    }
                } else {
                    return Err(denied_table(table));
                }
                self.check_returning(&ident, table, returning)
            }
            LogicalPlan::Select(query) => self.check_query_select(&ident, query),
            LogicalPlan::Alter(alter) => self.require_owner(&ident, &alter.table, &alter.table),
            LogicalPlan::RenameTable { old, .. } => self.require_owner(&ident, old, old),
            LogicalPlan::Explain { inner, .. } => self.check_plan_privileges_for(&ident, inner),
        }
    }
}

fn collect_column_refs(
    expr: &crate::sql::expr::Expr,
    cols: &mut Vec<String>,
    schema: &[crate::types::ColumnDef],
) {
    use crate::sql::expr::Expr;
    if let Expr::Column { idx, .. } = expr {
        if let Some(c) = schema.get(*idx) {
            if !cols.contains(&c.name) {
                cols.push(c.name.clone());
            }
        }
        return;
    }
    let mut stack: Vec<&Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            Expr::Column { idx, .. } => {
                if let Some(c) = schema.get(*idx) {
                    if !cols.contains(&c.name) {
                        cols.push(c.name.clone());
                    }
                }
            }
            Expr::ScalarSubquery { .. } | Expr::Exists { .. } => {}
            Expr::InSubquery { expr, .. } | Expr::AnyAllSubquery { expr, .. } => stack.push(expr),
            Expr::Unary { expr, .. } => stack.push(expr),
            Expr::Binary { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::IsNull { expr, .. } => stack.push(expr),
            Expr::InList { expr, list, .. } => {
                stack.push(expr);
                for x in list {
                    stack.push(x);
                }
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
                for (cond, res) in whens {
                    stack.push(cond);
                    stack.push(res);
                }
                if let Some(x) = else_result {
                    stack.push(x);
                }
            }
            Expr::Cast { expr, .. } => stack.push(expr),
            Expr::Function { args, .. } => {
                for a in args {
                    stack.push(a);
                }
            }
            Expr::Extract { expr, .. } => stack.push(expr),
            Expr::IsDistinctFrom { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::StrictNull { args, body, .. } => {
                for a in args {
                    stack.push(a);
                }
                stack.push(body);
            }
            Expr::Literal(_) | Expr::Default | Expr::Window { .. } | Expr::Aggregate { .. } => {}
        }
    }
}
