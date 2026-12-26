//! Multi-user access control: roles, memberships, table/column
//! privileges, ownership, and per-session effective identity.
//!
//! Model (PostgreSQL semantics, deliberately a subset — see
//! docs/USER-GUIDE.md):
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
use std::time::Duration;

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

/// Schema privilege bits (separate space): CREATE (new objects in
/// the schema), USAGE (access objects in the schema).
pub const SCHEMA_PRIV_CREATE: u8 = 1;
pub const SCHEMA_PRIV_USAGE: u8 = 2;
pub const SCHEMA_PRIV_ALL: u8 = SCHEMA_PRIV_CREATE | SCHEMA_PRIV_USAGE;

/// The single user schema. Its owner (the `schema:public` owners
/// row, falling back to the bootstrap user) holds every schema
/// privilege; PUBLIC holds USAGE only until CREATE is granted
/// (PostgreSQL 15+ default for `public`).
pub const PUBLIC_SCHEMA: &str = "public";

pub(crate) fn schema_privs_to_string(bits: u8) -> String {
    let mut out: Vec<&str> = Vec::new();
    if bits & SCHEMA_PRIV_CREATE != 0 {
        out.push("CREATE");
    }
    if bits & SCHEMA_PRIV_USAGE != 0 {
        out.push("USAGE");
    }
    out.join(",")
}

fn parse_schema_privs(s: &str) -> u8 {
    let mut bits = 0u8;
    for p in s.split(',') {
        match p.trim() {
            "CREATE" => bits |= SCHEMA_PRIV_CREATE,
            "USAGE" => bits |= SCHEMA_PRIV_USAGE,
            _ => {}
        }
    }
    bits
}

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
    /// Per-role GUC defaults from `ALTER ROLE ... SET` (#318: only
    /// `idle_in_transaction_session_timeout` / `idle_session_timeout`
    /// are stored today; other names remain accepted no-ops).
    /// Persisted as `ROLEGUC` lines in the `.roles` catalog.
    pub gucs: std::collections::BTreeMap<String, String>,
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
            gucs: std::collections::BTreeMap::new(),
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
    /// (schema, grantee) -> (SCHEMA_PRIV bits, grant_option); only
    /// `public` exists in the single-schema engine.
    pub schema_grants: BTreeMap<(String, String), (u8, bool)>,
    /// (schema, grantee, grantor) -> (bits, grant_option): the
    /// grantor records behind `schema_grants` (REVOKE CASCADE /
    /// RESTRICT dependency model, as for tables).
    pub schema_grant_grantors: BTreeMap<(String, String, String), (u8, bool)>,
    /// PostgreSQL 18 grants USAGE on `public` to PUBLIC implicitly;
    /// this flag records an explicit REVOKE of that implicit grant
    /// (a later GRANT USAGE TO PUBLIC clears it and stores an
    /// explicit grant instead).
    pub schema_public_usage_revoked: bool,
    pub next_oid: u64,
    /// Bumped on every mutation; per-session effective sets are cached
    /// against it (O(1) check per statement between mutations).
    pub version: u64,
}

/// R5-4 commit-coordination state for role-catalog mutations. The
/// snapshot->mutate->install step is optimistic (brief
/// `roles_write_lock` only, see `mutate_catalog`); the expensive,
/// blocking parts of a commit — `.roles` fsync (standalone) and
/// WAL/Raft proposal+ack (replicated) — happen *outside* that lock,
/// coordinated here:
///
/// * `persisted_version` / `pending` / `persisting`: group-commit
///   `.roles` persistence. One flusher writes the newest pending
///   snapshot (tmp+fsync+rename) while concurrent committers wait
///   only until *their* version (or a newer cumulative snapshot) is
///   durable, so N concurrent role DDLs share one fsync instead of
///   queueing N serialized fsyncs under the old lock.
/// * `next_proposal_ticket` / `abandoned_tickets`: replicated
///   proposals must reach the WAL in catalog-version order (each
///   record is a full snapshot; an out-of-order older snapshot would
///   regress followers). Tickets are assigned atomically with the
///   in-memory install in `mutate_catalog`, and a committer waits
///   for its ticket turn before proposing — without holding
///   `roles_write_lock`, so logins, checks and object DDL proceed.
#[derive(Debug, Default)]
pub(crate) struct RolesCommitState {
    /// Highest catalog version known durable in `.roles` on disk.
    pub persisted_version: u64,
    /// Newest snapshot waiting for the group-commit flusher.
    pub pending: Option<RoleCatalog>,
    /// A flusher thread is currently writing `pending` snapshots out.
    pub persisting: bool,
    /// Last persist failure `(version, message)`; committers waiting
    /// on that version (or older) surface it instead of hanging.
    pub persist_error: Option<(u64, String)>,
    /// Ticket whose proposal turn is current (tickets start at 1).
    pub next_proposal_ticket: u64,
    /// Tickets abandoned by cancelled/failed committers; the turn
    /// advancer skips them so one dead committer cannot wedge the
    /// sequencer.
    pub abandoned_tickets: std::collections::BTreeSet<u64>,
}

/// RAII handle for a held replicated-proposal turn (R5-4): dropping
/// it (on success, error, or panic unwind) advances the sequencer so
/// the next mutation's proposal can proceed in version order.
pub(crate) struct RolesProposalGuard<'a> {
    engine: &'a crate::Engine,
    ticket: u64,
    active: bool,
}

impl Drop for RolesProposalGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            self.engine.finish_roles_proposal_turn(self.ticket);
        }
    }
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
        for r in self.roles.values() {
            for (guc, value) in &r.gucs {
                out.push_str(&format!("ROLEGUC\t{}\t{}\t{}\n", r.name, guc, value));
            }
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
        for ((schema, grantee), (bits, go)) in &self.schema_grants {
            out.push_str(&format!(
                "SCHEMAGRANT\t{schema}\t{grantee}\t{}\t{}\n",
                schema_privs_to_string(*bits),
                *go as u8
            ));
        }
        for ((schema, grantee, grantor), (bits, go)) in &self.schema_grant_grantors {
            out.push_str(&format!(
                "SCHEMAGRANTOR\t{schema}\t{grantee}\t{grantor}\t{}\t{}\n",
                schema_privs_to_string(*bits),
                *go as u8
            ));
        }
        if self.schema_public_usage_revoked {
            out.push_str("SCHEMAUSAGEREVOKED\t1\n");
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
                        gucs: std::collections::BTreeMap::new(),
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
                "ROLEGUC" => {
                    if f.len() != 4 {
                        return None;
                    }
                    if let Some(role) = cat.roles.get_mut(f[1]) {
                        role.gucs.insert(f[2].to_string(), f[3].to_string());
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
                "SCHEMAGRANT" => {
                    if f.len() != 5 {
                        return None;
                    }
                    cat.schema_grants.insert(
                        (f[1].to_string(), migrate_grantee(f[2])),
                        (parse_schema_privs(f[3]), f[4] == "1"),
                    );
                }
                "SCHEMAGRANTOR" => {
                    if f.len() != 6 {
                        return None;
                    }
                    cat.schema_grant_grantors.insert(
                        (f[1].to_string(), migrate_grantee(f[2]), f[3].to_string()),
                        (parse_schema_privs(f[4]), f[5] == "1"),
                    );
                }
                "SCHEMAUSAGEREVOKED" => {
                    if f.len() != 2 {
                        return None;
                    }
                    cat.schema_public_usage_revoked = f[1] == "1";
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
        let schema_owner = self
            .owners
            .get(&format!("schema:{PUBLIC_SCHEMA}"))
            .cloned()
            .unwrap_or_else(|| "esuyo".to_string());
        let schema_keys: Vec<(String, String)> = self.schema_grants.keys().cloned().collect();
        for (s, g) in schema_keys {
            let has = self
                .schema_grant_grantors
                .keys()
                .any(|(ss, gg, _)| ss == &s && gg == &g);
            if !has {
                if let Some(v) = self.schema_grants.get(&(s.clone(), g.clone())).copied() {
                    self.schema_grant_grantors
                        .insert((s, g, schema_owner.clone()), v);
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

    fn schema_grant_bits_go(&self, s: &str, g: &str) -> (u8, u8) {
        let mut bits = 0u8;
        let mut go = 0u8;
        let mut any = false;
        for ((ss, gg, _), (b, o)) in &self.schema_grant_grantors {
            if ss == s && gg == g {
                any = true;
                bits |= b;
                if *o {
                    go |= b;
                }
            }
        }
        if !any {
            if let Some((b, o)) = self.schema_grants.get(&(s.to_string(), g.to_string())) {
                return (*b, if *o { *b } else { 0 });
            }
        }
        (bits, go)
    }

    fn recompute_schema_grant(&mut self, s: &str, g: &str) {
        if !self
            .schema_grant_grantors
            .keys()
            .any(|(ss, gg, _)| ss == s && gg == g)
        {
            self.schema_grants.remove(&(s.to_string(), g.to_string()));
            return;
        }
        let (bits, go) = self.schema_grant_bits_go(s, g);
        if bits == 0 && go == 0 {
            self.schema_grants.remove(&(s.to_string(), g.to_string()));
        } else {
            self.schema_grants
                .insert((s.to_string(), g.to_string()), (bits, go != 0));
        }
    }

    /// Schema-grant twin of [`Self::revoke_table_grant_cascade`]
    /// (single schema object, so the cascade walk stays flat).
    fn revoke_schema_grant_cascade(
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
            .schema_grant_grantors
            .keys()
            .any(|(ss, gg, _)| ss == s && gg == g)
        {
            if let Some(v) = self
                .schema_grants
                .get(&(s.to_string(), g.to_string()))
                .copied()
            {
                let grantor = self
                    .owners
                    .get(&format!("schema:{s}"))
                    .cloned()
                    .unwrap_or_else(|| "esuyo".to_string());
                self.schema_grant_grantors
                    .insert((s.to_string(), g.to_string(), grantor), v);
            }
        }
        let has_dependents = self
            .schema_grant_grantors
            .iter()
            .any(|((_, _, grantor), (rbits, _))| grantor == g && rbits & bits != 0);
        if has_dependents && !cascade {
            return Err(Error::DependentColumn(
                "dependent privileges exist".to_string(),
            ));
        }
        let (before_bits, before_go) = self.schema_grant_bits_go(s, g);
        let keys: Vec<(String, String, String)> = self
            .schema_grant_grantors
            .keys()
            .filter(|(ss, gg, grantor)| ss == s && gg == g && (executor_all || grantor == executor))
            .cloned()
            .collect();
        for k in keys {
            if grant_option_for {
                if let Some(rec) = self.schema_grant_grantors.get_mut(&k) {
                    rec.1 = false;
                }
            } else if let Some(rec) = self.schema_grant_grantors.get_mut(&k) {
                rec.0 &= !bits;
            }
            if !grant_option_for && self.schema_grant_grantors.get(&k).is_some_and(|r| r.0 == 0) {
                self.schema_grant_grantors.remove(&k);
            }
        }
        self.recompute_schema_grant(s, g);
        let (after_bits, after_go) = self.schema_grant_bits_go(s, g);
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
                .schema_grant_grantors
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
                let (bb, bg) = self.schema_grant_bits_go(s, &g2);
                let key = (s.to_string(), g2.clone(), holder.clone());
                if let Some(rec) = self.schema_grant_grantors.get_mut(&key) {
                    rec.0 &= !loss;
                }
                if self
                    .schema_grant_grantors
                    .get(&key)
                    .is_some_and(|r| r.0 == 0)
                {
                    self.schema_grant_grantors.remove(&key);
                }
                self.recompute_schema_grant(s, &g2);
                let (ab, ag) = self.schema_grant_bits_go(s, &g2);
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
#[cfg(feature = "server")]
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

/// Role password policy (owner decision 2026-12-16): at least 12
/// characters (Unicode scalar count), with at least one letter
/// (Unicode alphabetic), at least one ASCII digit and at least one
/// symbol (a character that is neither alphanumeric, whitespace nor
/// control). Returns `Some(problem)` naming what is missing, or
/// `None` when the password satisfies the policy. The password text
/// itself is never included in the problem string.
pub fn password_policy_problem(password: &str) -> Option<String> {
    let mut missing: Vec<&str> = Vec::new();
    if password.chars().count() < 12 {
        missing.push("at least 12 characters");
    }
    if !password.chars().any(|c| c.is_alphabetic()) {
        missing.push("at least one letter");
    }
    if !password.chars().any(|c| c.is_ascii_digit()) {
        missing.push("at least one digit");
    }
    if !password
        .chars()
        .any(|c| !c.is_alphanumeric() && !c.is_whitespace() && !c.is_control())
    {
        missing.push("at least one symbol");
    }
    if missing.is_empty() {
        None
    } else {
        Some(format!(
            "passwords must be at least 12 characters long and contain at least one letter, one digit and one symbol (missing: {})",
            missing.join(", ")
        ))
    }
}

/// Enforce [`password_policy_problem`] for `CREATE/ALTER ROLE ...
/// PASSWORD`, as SQLSTATE 22023 (`InvalidParameterValue`).
pub fn validate_role_password(password: &str) -> Result<()> {
    match password_policy_problem(password) {
        Some(problem) => Err(Error::InvalidParameterValue(problem)),
        None => Ok(()),
    }
}

/// Startup warning for a *configured* (gateway/server/backend)
/// password that fails the role policy: log only, never refuse —
/// pre-existing deployments keep working while operators are told
/// to rotate. The password text is never logged.
pub fn warn_if_weak_configured_password(password: Option<&str>, what: &str) {
    if let Some(pw) = password {
        if let Some(problem) = password_policy_problem(pw) {
            eprintln!(
                "[esuyo] WARNING: the configured {what} password is weak ({problem}); \
                 startup continues, but rotate to a password that satisfies the policy"
            );
        }
    }
}

/// Verifiers for a `PASSWORD '<pw>'` literal in CREATE/ALTER ROLE.
/// A pre-supplied SCRAM verifier (`SCRAM-SHA-256$...`, PostgreSQL's
/// `password_encryption` output) is accepted unchanged and exempt
/// from the plaintext policy; it carries no MD5 inner hash, so MD5
/// login is unavailable for such a role (SCRAM/cleartext verify
/// against the verifier as usual). Any other literal is checked
/// against the policy (22023) and then hashed.
fn verifiers_for_role_password(password: &str, username: &str) -> Result<(String, String)> {
    if let Some(rest) = password.strip_prefix("SCRAM-SHA-256$") {
        let _ = rest;
        if parse_verifier(password).is_some() {
            return Ok((password.to_string(), String::new()));
        }
        return Err(Error::InvalidParameterValue(
            "malformed SCRAM verifier in PASSWORD literal".to_string(),
        ));
    }
    validate_role_password(password)?;
    make_verifiers(password, username)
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
    /// The authenticated login identity for this connection; fixed at
    /// registration. `SET SESSION AUTHORIZATION DEFAULT` and
    /// `RESET SESSION AUTHORIZATION` restore this user, as in
    /// PostgreSQL. Distinct from `session_user`, which a superuser
    /// `SET SESSION AUTHORIZATION <other>` changes.
    pub login_user: String,
    pub session_user: String,
    pub current_user: String,
    pub cached_version: u64,
    pub effective: BTreeSet<String>,
    pub superuser: bool,
    /// Full identity captured at `BEGIN`: a plain
    /// `SET ROLE` / `SET SESSION AUTHORIZATION` inside a block is
    /// transactional in PostgreSQL and reverts on ROLLBACK —
    /// including the frozen `is_superuser` GUC triple, restored
    /// verbatim (never recomputed from the catalog at rollback
    /// time, so a mid-transaction `ALTER ROLE ... SUPERUSER` on
    /// another connection cannot move it).
    pub tx_role_snapshot: Option<SavedRoleIdentity>,
    /// Pre-`SET LOCAL ROLE` identity, restored at COMMIT and at
    /// ROLLBACK (the latter via `tx_role_snapshot`).
    pub local_role_saved: Option<SavedRoleIdentity>,
    /// Per-savepoint `(name, snapshot, local_saved)` stack, mirroring
    /// the engine's savepoint stack for ROLLBACK TO / RELEASE.
    pub savepoint_role_snapshots: RoleSavepointSnapshots,
    /// Frozen `is_superuser` GUC value for this session: the
    /// SUPERUSER attribute of `current_user` captured when the
    /// session identity last changed (login, `SET ROLE`,
    /// `SET SESSION AUTHORIZATION`). PostgreSQL recomputes the GUC
    /// on those switches but not when the catalog changes under a
    /// live session (`ALTER ROLE ... SUPERUSER` takes effect for
    /// the GUC only on reconnect), so this is deliberately decoupled
    /// from the live `superuser` enforcement bit above.
    /// `guc_superuser_for` records the `current_user` it was
    /// computed for; a mismatch triggers recomputation.
    pub guc_superuser: bool,
    pub guc_superuser_for: String,
    /// The `is_superuser` value captured for `session_user` at
    /// login / `SET SESSION AUTHORIZATION` (filled by the first
    /// lazy computation for a fresh session identity). PostgreSQL's
    /// `RESET ROLE` restores this captured value rather than
    /// recomputing it from the catalog, so a later `ALTER ROLE`
    /// does not move it; `SET ROLE` always recomputes (even to the
    /// same user) and does not overwrite this capture.
    pub session_guc_superuser: Option<bool>,
    /// The `is_superuser` value captured for the authenticated
    /// login user at registration (or when the gateway FLOOR
    /// rebases the login). PostgreSQL restores this verbatim on
    /// `DISCARD ALL`, `SET SESSION AUTHORIZATION DEFAULT` and
    /// `RESET SESSION AUTHORIZATION` — those forms do NOT
    /// recompute from the catalog, so a later `ALTER ROLE ...
    /// SUPERUSER/NOSUPERUSER` does not move them (measured on
    /// PG 18.7). Explicit `SET SESSION AUTHORIZATION <login>`
    /// naming the login user DOES recompute, and does not
    /// overwrite this capture.
    pub login_guc_superuser: Option<bool>,
}

/// `(session_user, current_user, guc_superuser, guc_superuser_for,
/// session_guc_superuser)` captured at a transaction boundary.
pub(crate) type SavedRoleIdentity = (String, String, bool, String, Option<bool>);

/// `(name, snapshot, local_saved)` per savepoint.
pub(crate) type RoleSavepointSnapshots =
    Vec<(String, SavedRoleIdentity, Option<SavedRoleIdentity>)>;

/// Snapshot installed thread-locally for one statement so expression
/// evaluation (`current_user`, `has_table_privilege`, …) can answer
/// without an engine reference.
#[derive(Debug, Clone)]
pub struct IdentitySnapshot {
    /// Authenticated login user (see `SessionRole::login_user`):
    /// the target of `SET SESSION AUTHORIZATION DEFAULT` /
    /// `RESET SESSION AUTHORIZATION`, and a user a switched session
    /// may always switch back to without superuser.
    pub login_user: String,
    pub session_user: String,
    pub current_user: String,
    pub effective: BTreeSet<String>,
    pub superuser: bool,
    /// Frozen `is_superuser` GUC value for the session (see
    /// `SessionRole::guc_superuser`): what `current_setting` /
    /// `SHOW is_superuser` report, as in PostgreSQL.
    pub guc_superuser: bool,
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

/// Install an existing snapshot Arc (nested statement entry reusing
/// the outer statement's snapshot; R10 speed fix).
pub(crate) fn enter_identity_arc(snap: Arc<IdentitySnapshot>) -> Option<Arc<IdentitySnapshot>> {
    IDENTITY.with(|c| c.borrow_mut().replace(snap))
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
        login_user: "esuyo".to_string(),
        session_user: "esuyo".to_string(),
        current_user: "esuyo".to_string(),
        effective: BTreeSet::from(["esuyo".to_string()]),
        superuser: true,
        guc_superuser: true,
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

/// Session-identity form of one statement, as decided by this
/// module's own tokenizer ([`lex`]). The gateway classifies client
/// statements with this same function (see
/// `crate::gateway::classify::session_authorization_target`), so
/// the gateway's view of "is this an identity change, and to whom"
/// can never diverge from what the engine executes: comments,
/// quoting and whitespace are tokenized identically on both sides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SsaForm {
    /// `SET SESSION AUTHORIZATION <name>` (unquoted names are
    /// already lowercased by `lex`, quoted names keep their case).
    Named(String),
    /// `SET SESSION AUTHORIZATION FLOOR <name>`: also rebase the
    /// session's login (floor) user to `<name>`. Only a session
    /// that is itself superuser may set the floor; the gateway
    /// uses this form when it applies the client identity on a
    /// backend connection logged in as the backend user, so a
    /// later client `... DEFAULT` / `RESET SESSION
    /// AUTHORIZATION` restores the client identity, never the
    /// backend login user.
    Floored(String),
    /// `SET SESSION AUTHORIZATION DEFAULT` or
    /// `RESET SESSION AUTHORIZATION`.
    DefaultRestore,
    /// `DISCARD ALL`.
    DiscardAll,
}

/// Classify one statement (already split at `;` by the caller, or a
/// single statement) as a session-identity statement using [`lex`].
/// `Ok(None)` = not an identity statement. `Err(())` = the
/// statement opens like an identity change but cannot be tokenized
/// into exactly one of the forms above; callers that must fail
/// closed (the gateway) refuse it.
pub(crate) fn session_authorization_form(sql: &str) -> std::result::Result<Option<SsaForm>, ()> {
    // Cheap prefix gate (same scan the role dispatch uses): only
    // SET/RESET/DISCARD-led statements can be identity changes, and
    // the hot path (SELECT/INSERT/...) never pays for a full lex.
    let (first, _) = first_two_words(sql);
    if !matches!(first.as_str(), "set" | "reset" | "discard") {
        return Ok(None);
    }
    let toks = lex(sql);
    // Trailing semicolons carry no meaning here.
    let mut end = toks.len();
    while end > 0 && toks[end - 1] == Tok::Sym(';') {
        end -= 1;
    }
    let toks = &toks[..end];
    let word = |i: usize| -> Option<&str> {
        match toks.get(i) {
            Some(Tok::Word(w)) => Some(w.as_str()),
            _ => None,
        }
    };
    let ident_at = |i: usize| -> Option<String> {
        match toks.get(i) {
            Some(Tok::Word(w)) => Some(w.clone()),
            Some(Tok::Ident(s)) => Some(s.clone()),
            _ => None,
        }
    };
    match first.as_str() {
        "discard" => {
            if word(1) == Some("all") {
                if toks.len() == 2 {
                    Ok(Some(SsaForm::DiscardAll))
                } else {
                    Err(())
                }
            } else {
                Ok(None)
            }
        }
        "set" => {
            // SET SESSION AUTHORIZATION ...
            if word(1) == Some("session") && word(2) == Some("authorization") {
                let mut i = 3;
                let floored = word(i) == Some("floor");
                if floored {
                    i += 1;
                }
                if toks.len() != i + 1 {
                    return Err(());
                }
                return match ident_at(i) {
                    Some(name) if name == "default" && !floored => {
                        Ok(Some(SsaForm::DefaultRestore))
                    }
                    Some(name) if name == "default" => Err(()),
                    Some(name) => Ok(Some(if floored {
                        SsaForm::Floored(name)
                    } else {
                        SsaForm::Named(name)
                    })),
                    None => Err(()),
                };
            }
            // SET LOCAL SESSION AUTHORIZATION ... opens like an
            // identity change: fail closed.
            if word(1) == Some("local")
                && word(2) == Some("session")
                && word(3) == Some("authorization")
            {
                return Err(());
            }
            // SET AUTHORIZATION <name> (no SESSION): the pg layer
            // routes it here; fail closed rather than guess.
            if word(1) == Some("authorization") {
                return Err(());
            }
            Ok(None)
        }
        "reset" => {
            // RESET SESSION AUTHORIZATION
            if word(1) == Some("session") && word(2) == Some("authorization") {
                return if toks.len() == 3 {
                    Ok(Some(SsaForm::DefaultRestore))
                } else {
                    Err(())
                };
            }
            // RESET SESSION <not AUTHORIZATION> is a plain GUC reset.
            Ok(None)
        }
        _ => Ok(None),
    }
}

/// First two `Word` tokens of `sql` (lowercased), scanning only the
/// statement prefix (whitespace/comments skipped, mirroring `lex`).
/// Empty string when the token is absent or not a word. This is the
/// R9 speed fix for the role-statement classifiers: they previously
/// ran `lex` over the ENTIRE statement text on every statement —
/// for a 1000-row `INSERT ... VALUES` that is thousands of token
/// allocations before the fast-insert path even runs (measured
/// +15-18% on multi-row INSERT). Role/grant statements themselves
/// still lex in full inside the dispatch paths.
fn first_two_words(sql: &str) -> (String, String) {
    fn scan_word(bytes: &[u8], i: &mut usize) -> String {
        // Skip whitespace and comments (same shapes as `lex`).
        loop {
            while *i < bytes.len() && matches!(bytes[*i], b' ' | b'\t' | b'\n' | b'\r') {
                *i += 1;
            }
            if bytes.get(*i) == Some(&b'-') && bytes.get(*i + 1) == Some(&b'-') {
                while *i < bytes.len() && bytes[*i] != b'\n' {
                    *i += 1;
                }
                continue;
            }
            if bytes.get(*i) == Some(&b'/') && bytes.get(*i + 1) == Some(&b'*') {
                *i += 2;
                while *i + 1 < bytes.len() && !(bytes[*i] == b'*' && bytes[*i + 1] == b'/') {
                    *i += 1;
                }
                *i = (*i + 2).min(bytes.len());
                continue;
            }
            break;
        }
        let start = *i;
        while *i < bytes.len()
            && (bytes[*i].is_ascii_alphanumeric()
                || bytes[*i] == b'_'
                || bytes[*i] == b'$'
                || bytes[*i] >= 0x80)
        {
            *i += 1;
        }
        if *i == start {
            // Not a word start (quote, paren, operator, ...): mirror
            // `lex` reporting a non-Word token by returning empty.
            // Consume one byte so a second call still progresses.
            *i = (*i + 1).min(bytes.len());
            return String::new();
        }
        // SAFETY of slicing: word bytes are ASCII or >=0x80 (UTF-8
        // continuation); the slice is a whole &str span of `sql`.
        String::from_utf8_lossy(&bytes[start..*i]).to_ascii_lowercase()
    }
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let first = scan_word(bytes, &mut i);
    let second = if first.is_empty() {
        String::new()
    } else {
        scan_word(bytes, &mut i)
    };
    (first, second)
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

/// True for `SET LOCAL ROLE ...` / `SET LOCAL SESSION ROLE ...` /
/// `SET LOCAL SESSION AUTHORIZATION ...` (the caller already knows
/// the first two words are `set local`). Only these LOCAL forms are
/// role statements; `SET LOCAL <guc>` stays with the session-param
/// handling.
fn set_local_role_sql(sql: &str) -> bool {
    let toks = lex(sql);
    let word = |i: usize| -> Option<&str> {
        match toks.get(i) {
            Some(Tok::Word(w)) => Some(w.as_str()),
            _ => None,
        }
    };
    word(2) == Some("role")
        || (word(2) == Some("session") && matches!(word(3), Some("role") | Some("authorization")))
}

/// Shared statement classifier for role/privilege/owner statements
/// handled by [`Engine::try_role_statement`] instead of the SQL
/// parser. Also used by the pgwire extended-protocol parse/describe
/// hooks so prepared role/grant DDL works (R4-4).
pub(crate) fn is_role_statement_sql(sql: &str) -> bool {
    // R9 speed fix: prefix scan only (see try_role_statement); the
    // ALTER TABLE ... OWNER check below still lexes in full, but
    // only for ALTER TABLE statements.
    let (first_owned, second_owned) = first_two_words(sql);
    let first = first_owned.as_str();
    let second = second_owned.as_str();
    if first.is_empty() {
        return false;
    }
    if (first == "create" && (second == "role" || second == "user" || second == "sequence"))
        || (first == "alter" && (second == "role" || second == "user"))
        || (first == "drop" && (second == "role" || second == "user" || second == "sequence"))
        || first == "grant"
        || first == "revoke"
        || (first == "set" && (second == "role" || second == "session"))
        || (first == "set" && second == "local" && set_local_role_sql(sql))
        || (first == "reset" && (second == "role" || second == "session"))
        || (first == "discard")
        || (first == "alter" && second == "default")
    {
        return true;
    }
    // ALTER TABLE [IF EXISTS] <table> OWNER TO <role>
    if first == "alter" && second == "table" {
        let toks = lex(sql);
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

    /// Record the verifiers for the configured bootstrap password
    /// (R9-1), set by the wire server at startup. The synthesized
    /// virtual bootstrap row carries them, so materialising that row
    /// via a non-password ALTER ROLE keeps the configured login
    /// working (PostgreSQL parity). No password policy is applied to
    /// the configured password here — it was already accepted (with
    /// at most a startup warning) by the server front-end.
    pub fn set_bootstrap_verifier(&self, verifier: String, md5_hex: String) {
        *self
            .bootstrap_verifier
            .write()
            .unwrap_or_else(|p| p.into_inner()) = Some((verifier, md5_hex));
    }

    fn bootstrap_verifier_pair(&self) -> Option<(String, String)> {
        self.bootstrap_verifier
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// The synthesized virtual bootstrap row: oid 10, LOGIN,
    /// SUPERUSER, carrying the configured bootstrap verifiers when
    /// the wire server supplied them (R9-1).
    fn synth_bootstrap_def(&self, name: &str) -> RoleDef {
        let mut r = RoleDef::new(10, name);
        r.login = true;
        r.superuser = true;
        if let Some((verifier, md5_hex)) = self.bootstrap_verifier_pair() {
            r.verifier = Some(verifier);
            r.md5_hex = Some(md5_hex);
        }
        r
    }

    /// Snapshot of the role catalog (cloned; catalogs are small).
    pub fn roles_snapshot(&self) -> RoleCatalog {
        (**self.roles.read().unwrap_or_else(|p| p.into_inner())).clone()
    }

    /// One per-role GUC default stored by `ALTER ROLE ... SET`
    /// (#318), if any. Seeded into wire session params at login.
    pub(crate) fn role_guc_get(&self, user: &str, name: &str) -> Option<String> {
        self.roles_snapshot_arc()
            .roles
            .get(user)
            .and_then(|r| r.gucs.get(name).cloned())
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
            return Some(self.synth_bootstrap_def(name));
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
            out.push(self.synth_bootstrap_def(&bootstrap));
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
        let version = cat.version;
        *self.roles.write().unwrap_or_else(|p| p.into_inner()) = Arc::new(cat);
        // The loaded file already holds this version durably.
        let mut st = self
            .roles_commit_lock
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        st.persisted_version = st.persisted_version.max(version);
    }

    fn commit_state(&self) -> std::sync::MutexGuard<'_, RolesCommitState> {
        self.roles_commit_lock
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }

    /// Physical `.roles` write (atomic temp-file + rename + fsync,
    /// like `.views/`). Callers hold `roles_file_lock`; in-memory
    /// engines keep the catalog in RAM only. Does not touch
    /// `persisted_version` — callers update it after success.
    fn write_roles_file(&self, cat: &RoleCatalog) -> Result<()> {
        if let Some(path) = self.roles_dir_file() {
            if let Some(parent) = path.parent() {
                // #426: a dir left unproven by an earlier failed
                // sync must be re-synced on retry, not trusted
                // because it now exists.
                let parent_existed = parent.is_dir() && !crate::partition::entry_unproven(parent);
                // #430: register before creating, so a failure at
                // any step (partial `create_dir_all_private` or the
                // root sync) leaves `.roles` unproven for the retry.
                if !parent_existed {
                    crate::partition::mark_entry_unproven(parent);
                }
                if let Err(e) = create_dir_all_private(parent) {
                    if !parent_existed {
                        let _ = std::fs::remove_dir(parent);
                    }
                    return Err(e.into());
                }
                if !parent_existed {
                    // Journal the new `.roles` directory entry in
                    // the data root before the file rename below
                    // can be acked (issue #418 audit).
                    let root_dir = parent
                        .parent()
                        .filter(|r| !r.as_os_str().is_empty())
                        .map(|r| r.to_path_buf());
                    match root_dir {
                        Some(root) => {
                            crate::partition::prove_entry_unit(parent, &[root], || {
                                let _ = std::fs::remove_dir(parent);
                            })?;
                        }
                        None => crate::partition::clear_entry_unproven(parent),
                    }
                }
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
                // #430: the rename publish + this root sync are one
                // proven unit for the `.roles` file entry: register
                // before syncing so a failed sync leaves the file
                // unproven for the next persist (which re-syncs
                // unconditionally and clears the mark). No file
                // rollback: the rename already published this
                // catalog over the previous file, so removing it
                // would lose more than the failed sync does.
                crate::partition::prove_entry_unit(&path, &[parent.to_path_buf()], || {})?;
            }
        }
        Ok(())
    }

    /// Synchronously persist `cat` to `<root>/.roles` (apply path).
    /// Version-guarded: a snapshot at or below the already-durable
    /// version is skipped (catalogs are cumulative, so the durable
    /// file already contains its changes). Physical writes are
    /// serialized by `roles_file_lock` (the tmp path is fixed).
    pub(crate) fn persist_roles(&self, cat: &RoleCatalog) -> Result<()> {
        if self.roles_dir_file().is_none() {
            return Ok(());
        }
        let _file_guard = self.roles_file_lock.lock();
        {
            let st = self.commit_state();
            if st.persisted_version >= cat.version {
                return Ok(());
            }
        }
        self.write_roles_file(cat)?;
        let mut st = self.commit_state();
        st.persisted_version = st.persisted_version.max(cat.version);
        if st
            .persist_error
            .as_ref()
            .is_some_and(|(v, _)| *v <= cat.version)
        {
            st.persist_error = None;
        }
        self.roles_commit_cond.notify_all();
        Ok(())
    }

    /// Group-commit persist for the standalone commit path (R5-4):
    /// records `cat` as the newest pending snapshot and returns once
    /// a version >= `cat.version` is durable. The first caller (or a
    /// waiter after a failed flush) becomes the flusher and writes
    /// outside every catalog lock; concurrent committers coalesce
    /// onto the same fsync instead of serializing one fsync each
    /// behind `roles_write_lock`. Durability-before-ack is preserved:
    /// no caller returns successfully before its version is on disk.
    pub(crate) fn persist_roles_coalesced(&self, cat: &RoleCatalog) -> Result<()> {
        if self.roles_dir_file().is_none() {
            return Ok(());
        }
        let version = cat.version;
        let mut st = self.commit_state();
        if st.persisted_version >= version {
            return Ok(());
        }
        if let Some(err) = &st.persist_error {
            if err.0 >= version {
                return Err(Error::Io(std::io::Error::other(err.1.clone())));
            }
        }
        let replace = match &st.pending {
            Some(p) => version > p.version,
            None => true,
        };
        if replace {
            st.pending = Some(cat.clone());
        }
        if st.persisting {
            // Waiter: sleep until our version is durable or the
            // flusher reports failure for it.
            loop {
                let (st2, timeout) = self
                    .roles_commit_cond
                    .wait_timeout(st, Duration::from_millis(200))
                    .unwrap_or_else(|p| p.into_inner());
                st = st2;
                if st.persisted_version >= version {
                    return Ok(());
                }
                if let Some(err) = &st.persist_error {
                    if err.0 >= version {
                        return Err(Error::Io(std::io::Error::other(err.1.clone())));
                    }
                }
                if timeout.timed_out() && !st.persisting {
                    // Flusher exited without persisting our version:
                    // the success path always drains `pending` before
                    // clearing `persisting`, but the error path may
                    // leave a waiter's snapshot queued with
                    // `persisting == false` — taken over here, keeping
                    // the newest queued snapshot (ours or a newer
                    // waiter's) and writing it as the new flusher.
                    // (Previously this required `pending.is_none()`,
                    // which a queued waiter's own snapshot defeats:
                    // the waiter would loop forever.)
                    let replace = match &st.pending {
                        Some(p) => version > p.version,
                        None => true,
                    };
                    if replace {
                        st.pending = Some(cat.clone());
                    }
                    break;
                }
            }
        }
        // Flusher path (first caller, or takeover after wait): claim
        // the flusher role and drain pending snapshots until none
        // remain, writing without holding the commit-state lock.
        st.persisting = true;
        loop {
            let to_write = st.pending.take();
            let Some(to_write) = to_write else {
                st.persisting = false;
                self.roles_commit_cond.notify_all();
                return if st.persisted_version >= version {
                    Ok(())
                } else {
                    // Our snapshot was superseded by a newer one the
                    // flusher already wrote is impossible here (we
                    // just took the newest pending); treat as error
                    // rather than acknowledging undurably.
                    Err(Error::Io(std::io::Error::other(
                        ".roles persist lost its snapshot",
                    )))
                };
            };
            let write_version = to_write.version;
            drop(st);
            let result = {
                let _file_guard = self.roles_file_lock.lock();
                self.write_roles_file(&to_write)
            };
            st = self.commit_state();
            match result {
                Ok(()) => {
                    st.persisted_version = st.persisted_version.max(write_version);
                    if st
                        .persist_error
                        .as_ref()
                        .is_some_and(|(v, _)| *v <= write_version)
                    {
                        st.persist_error = None;
                    }
                    self.roles_commit_cond.notify_all();
                    if st.pending.is_none() {
                        st.persisting = false;
                        self.roles_commit_cond.notify_all();
                        return Ok(());
                    }
                    // Newer snapshot arrived meanwhile: keep flushing.
                }
                Err(e) => {
                    let msg = e.to_string();
                    st.persist_error = Some((write_version, msg.clone()));
                    st.persisting = false;
                    self.roles_commit_cond.notify_all();
                    return Err(Error::Io(std::io::Error::other(msg)));
                }
            }
        }
    }

    /// Install `cat` as the live catalog (disk + memory) and repair
    /// session state. Version-guarded: a snapshot older than the live
    /// catalog is ignored (replicated apply is log-ordered, but a
    /// locally pre-installed optimistic mutation (R5-4) may already
    /// be ahead of an older snapshot being applied).
    pub(crate) fn install_role_catalog(&self, cat: RoleCatalog) -> Result<()> {
        // `<=` (roles7): an equal-version snapshot is the same
        // mutation already live — the leader's optimistic install
        // (`mutate_catalog`/`object_created_record`) or a replayed
        // record — never a distinct change, because every version
        // is allocated exactly once under `roles_write_lock`
        // (`install_optimistic`/`mutate_catalog`) or in WAL apply
        // order. Ignoring it (instead of replacing) makes a racing
        // equal-version snapshot harmless instead of a clobber.
        if cat.version <= self.roles_snapshot().version {
            return Ok(());
        }
        self.persist_roles(&cat)?;
        let _install_guard = self.roles_write_lock.lock();
        if cat.version <= self.roles_snapshot().version {
            return Ok(());
        }
        self.install_in_memory(cat);
        Ok(())
    }

    /// Swap `cat` in as the live in-memory catalog (no disk I/O) and
    /// repair session state: sessions whose user was dropped (or
    /// whose current role was dropped) are terminated / reset.
    /// Callers that need atomicity with a version check hold
    /// `roles_write_lock` across check+call (see `mutate_catalog`).
    pub(crate) fn install_in_memory(&self, cat: RoleCatalog) {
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
        // Allocate the version + snapshot atomically via the same
        // optimistic install the standalone hooks use (roles7):
        // previously this read a snapshot outside
        // `roles_write_lock` and derived `version + 1`, so a CREATE
        // racing a role mutation could mint a second snapshot at
        // the same version and clobber the first at apply time.
        // Now the version is minted exactly once under the lock and
        // installed locally; the piggybacked WAL record carries
        // that identical snapshot, and `install_role_catalog`'s
        // equal-version guard makes the leader's own apply a no-op.
        let owner = self.session_identity_for(None).current_user;
        let key_owned = key.to_string();
        let installed = self.install_optimistic(|cat| {
            if cat.roles.is_empty() {
                return false;
            }
            cat.owners.insert(key_owned.clone(), owner.clone());
            // ALTER DEFAULT PRIVILEGES for tables (not views/functions).
            if !key_owned.starts_with("func:") && !self.view_exists(&key_owned) {
                self.apply_default_privs(cat, &owner, &key_owned);
            }
            true
        });
        installed.map(|cat| crate::repl::RecordKind::RoleCatalog {
            text: cat.serialize(),
        })
    }

    /// Optimistic catalog mutation shared by the standalone
    /// object-lifecycle hooks (R5-4): run `f` on a snapshot clone,
    /// then install under a brief `roles_write_lock` only if the
    /// catalog version is still the snapshot's; otherwise re-run
    /// `f` on the fresh snapshot. `f` must be idempotent on a fresh
    /// clone and return whether it changed anything. Returns the
    /// installed catalog (already live in memory; disk persistence
    /// is the caller's coalesced step). No lock is ever held across
    /// closure evaluation or disk I/O.
    fn install_optimistic<F>(&self, mut f: F) -> Option<RoleCatalog>
    where
        F: FnMut(&mut RoleCatalog) -> bool,
    {
        loop {
            let base = self.roles_snapshot_arc();
            let base_version = base.version;
            let mut cat = (*base).clone();
            if !f(&mut cat) {
                return None;
            }
            cat.version = base_version.wrapping_add(1);
            let _guard = self.roles_write_lock.lock();
            if self.roles_snapshot_arc().version == base_version {
                self.install_in_memory(cat.clone());
                return Some(cat);
            }
            // A concurrent mutation installed first: retry on the
            // fresh snapshot so neither update is lost.
        }
    }

    /// Persist an optimistic standalone install, rolling the
    /// in-memory catalog back to `base` on failure (roles7): a
    /// `.roles` write error must surface to the caller and must not
    /// leave memory ahead of disk (the install would silently
    /// revert on restart). Rollback is version-guarded, so a
    /// mutation chained onto this install is not clobbered.
    fn persist_optimistic_or_rollback(
        &self,
        base: &RoleCatalog,
        installed: &RoleCatalog,
    ) -> Result<()> {
        match self.persist_roles_coalesced(installed) {
            Ok(()) => Ok(()),
            Err(e) => {
                self.rollback_role_install(base, installed.version);
                Err(e)
            }
        }
    }

    /// Standalone (non-replicated) counterpart of
    /// [`Self::object_created_record`]: mutate + persist locally.
    pub(crate) fn note_object_created(&self, key: &str) -> Result<()> {
        let owner = self.session_identity_for(None).current_user;
        let key_owned = key.to_string();
        let base = self.roles_snapshot();
        let installed = self.install_optimistic(|cat| {
            if cat.roles.is_empty() {
                return false;
            }
            cat.owners.insert(key_owned.clone(), owner.clone());
            if !key_owned.starts_with("func:") && !self.view_exists(&key_owned) {
                self.apply_default_privs(cat, &owner, &key_owned);
            }
            true
        });
        match installed {
            Some(cat) => self.persist_optimistic_or_rollback(&base, &cat),
            None => Ok(()),
        }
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
    /// executes standalone (optimistic install, R5-4: never holds
    /// `roles_write_lock` across the `.roles` persist).
    pub(crate) fn catalog_object_dropped(&self, key: &str) -> Result<()> {
        let key_owned = key.to_string();
        let base = self.roles_snapshot();
        if let Some(cat) = self.install_optimistic(|cat| Self::catalog_drop_inner(cat, &key_owned))
        {
            self.persist_optimistic_or_rollback(&base, &cat)?;
        }
        Ok(())
    }

    /// Apply-path variant of [`Self::catalog_object_dropped`]: the
    /// caller is already inside the ordered WAL/raft apply path and
    /// installs the snapshot directly (replicated order makes the
    /// install race-free; `install_role_catalog` version-guards it).
    pub(crate) fn catalog_object_dropped_applied(&self, key: &str) {
        let mut cat = self.roles_snapshot();
        if cat.roles.is_empty() && cat.owners.is_empty() {
            return;
        }
        if Self::catalog_drop_inner(&mut cat, key) {
            cat.version = cat.version.wrapping_add(1);
            let _ = self.install_role_catalog(cat);
        }
    }

    /// The drop-cleanup mutation itself; returns whether anything
    /// changed. Pure function of the catalog (every node derives the
    /// same result from the same snapshot).
    fn catalog_drop_inner(cat: &mut RoleCatalog, key: &str) -> bool {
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
        changed
    }

    /// Local deterministic rename of owner/grant keys (RENAME TABLE
    /// standalone; optimistic install, R5-4).
    pub(crate) fn catalog_object_renamed(&self, old: &str, new: &str) -> Result<()> {
        let (old_owned, new_owned) = (old.to_string(), new.to_string());
        let base = self.roles_snapshot();
        if let Some(cat) =
            self.install_optimistic(|cat| Self::catalog_rename_inner(cat, &old_owned, &new_owned))
        {
            self.persist_optimistic_or_rollback(&base, &cat)?;
        }
        Ok(())
    }

    /// Apply-path variant of [`Self::catalog_object_renamed`] (see
    /// [`Self::catalog_object_dropped_applied`]).
    pub(crate) fn catalog_object_renamed_applied(&self, old: &str, new: &str) {
        let mut cat = self.roles_snapshot();
        if cat.roles.is_empty() && cat.owners.is_empty() {
            return;
        }
        if Self::catalog_rename_inner(&mut cat, old, new) {
            cat.version = cat.version.wrapping_add(1);
            let _ = self.install_role_catalog(cat);
        }
    }

    /// The rename mutation itself; returns whether anything changed.
    fn catalog_rename_inner(cat: &mut RoleCatalog, old: &str, new: &str) -> bool {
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
        changed
    }

    // -- sessions ---------------------------------------------------

    /// Catalog SUPERUSER attribute for `user` (the same rule the
    /// lazy GUC computation in `identity_for_session` uses).
    fn catalog_is_superuser(&self, user: &str) -> bool {
        let cat = self.roles_snapshot_arc();
        if cat.roles.contains_key(user) {
            cat.roles.get(user).is_some_and(|d| d.superuser)
        } else {
            user == self.bootstrap_user_name()
        }
    }

    /// Capture the full identity (users + frozen GUC triple).
    fn capture_role_identity(s: &SessionRole) -> SavedRoleIdentity {
        (
            s.session_user.clone(),
            s.current_user.clone(),
            s.guc_superuser,
            s.guc_superuser_for.clone(),
            s.session_guc_superuser,
        )
    }

    /// Restore a captured identity verbatim (users + GUC triple);
    /// privileges are recomputed from the catalog on next use.
    fn restore_role_identity(s: &mut SessionRole, snap: &SavedRoleIdentity) {
        s.session_user = snap.0.clone();
        s.current_user = snap.1.clone();
        s.guc_superuser = snap.2;
        s.guc_superuser_for = snap.3.clone();
        s.session_guc_superuser = snap.4;
        s.cached_version = u64::MAX;
    }

    /// Restore the login user's frozen GUC capture onto `s`
    /// (whose users must already be the login user). Without a
    /// capture yet, clear the sentinel so the next snapshot
    /// computes (and captures) from the catalog.
    fn restore_login_guc(s: &mut SessionRole) {
        if let Some(v) = s.login_guc_superuser {
            s.guc_superuser = v;
            s.guc_superuser_for = s.login_user.clone();
            s.session_guc_superuser = Some(v);
        } else {
            s.guc_superuser_for = String::new();
            s.session_guc_superuser = None;
        }
    }

    /// Register (or re-register) the wire identity for a session id.
    /// The login user's `is_superuser` capture is frozen HERE, at
    /// authentication time, matching PostgreSQL: a later
    /// `ALTER ROLE` on another connection must not move the value
    /// `DISCARD ALL` / `... DEFAULT` restores.
    pub fn register_role_session(&self, sid: u64, user: &str) {
        // Pinning the GUC state here makes role-session registration
        // the single liveness point for wire logins (#195);
        // `clear_role_session` unpins by removing the state.
        self.session_guc_register(sid);
        let sup = self.catalog_is_superuser(user);
        let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
        sessions.insert(
            sid,
            SessionRole {
                login_user: user.to_string(),
                session_user: user.to_string(),
                current_user: user.to_string(),
                cached_version: u64::MAX,
                effective: BTreeSet::new(),
                superuser: false,
                tx_role_snapshot: None,
                local_role_saved: None,
                savepoint_role_snapshots: Vec::new(),
                guc_superuser: sup,
                guc_superuser_for: user.to_string(),
                session_guc_superuser: Some(sup),
                login_guc_superuser: Some(sup),
            },
        );
        self.terminated_role_sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&sid);
    }

    /// `SET SESSION AUTHORIZATION <target>` on an existing session:
    /// updates `session_user`/`current_user` but preserves the
    /// authenticated `login_user`, so a later switch back to the
    /// login user (`... DEFAULT` / `RESET SESSION AUTHORIZATION`,
    /// or naming the login user directly) stays possible. For a
    /// session with no registered entry (embedded callers), the
    /// entry is created with `login_fallback` as the login user.
    /// `SET SESSION AUTHORIZATION FLOOR <target>`: like
    /// [`Self::set_session_authorization`] but also rebases the
    /// session's login (floor) user to `target`. The caller
    /// (`stmt_set_role`) only allows this when the current session
    /// identity is superuser, which is exactly the moment the
    /// gateway applies a client identity on a backend connection
    /// logged in as the backend user: from then on, `DEFAULT` /
    /// `RESET SESSION AUTHORIZATION` on that connection restore
    /// the client, never the backend user.
    /// `RESET ROLE` GUC handling: restore the value captured for
    /// the session user at login / `SET SESSION AUTHORIZATION`
    /// (no catalog recomputation). Without a capture yet, clear
    /// the sentinel so the next snapshot computes from the
    /// catalog (and captures it).
    fn restore_session_guc(s: &mut SessionRole) {
        if let Some(v) = s.session_guc_superuser {
            s.guc_superuser = v;
            s.guc_superuser_for = s.session_user.clone();
        } else {
            s.guc_superuser_for = String::new();
        }
    }

    pub fn set_session_authorization_floored(&self, sid: u64, target: &str) {
        let sup = self.catalog_is_superuser(target);
        let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
        sessions.insert(
            sid,
            SessionRole {
                login_user: target.to_string(),
                session_user: target.to_string(),
                current_user: target.to_string(),
                cached_version: u64::MAX,
                effective: BTreeSet::new(),
                superuser: false,
                tx_role_snapshot: None,
                local_role_saved: None,
                savepoint_role_snapshots: Vec::new(),
                guc_superuser: sup,
                guc_superuser_for: target.to_string(),
                session_guc_superuser: Some(sup),
                login_guc_superuser: Some(sup),
            },
        );
        self.terminated_role_sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&sid);
    }

    pub fn set_session_authorization(&self, sid: u64, target: &str, login_fallback: &str) {
        let login_sup = self.catalog_is_superuser(login_fallback);
        // Capture the target's SUPERUSER attribute NOW, at the
        // switch moment (PostgreSQL recomputes on
        // SET SESSION AUTHORIZATION): a lazy capture at the next
        // statement would wrongly observe an intervening
        // ALTER ROLE ... SUPERUSER on another connection.
        let target_sup = self.catalog_is_superuser(target);
        let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
        match sessions.get_mut(&sid) {
            Some(s) => {
                s.session_user = target.to_string();
                s.current_user = target.to_string();
                s.cached_version = u64::MAX;
                s.guc_superuser = target_sup;
                s.guc_superuser_for = target.to_string();
                s.session_guc_superuser = Some(target_sup);
            }
            None => {
                sessions.insert(
                    sid,
                    SessionRole {
                        login_user: login_fallback.to_string(),
                        session_user: target.to_string(),
                        current_user: target.to_string(),
                        cached_version: u64::MAX,
                        effective: BTreeSet::new(),
                        superuser: false,
                        tx_role_snapshot: None,
                        local_role_saved: None,
                        savepoint_role_snapshots: Vec::new(),
                        guc_superuser: target_sup,
                        guc_superuser_for: target.to_string(),
                        session_guc_superuser: Some(target_sup),
                        login_guc_superuser: Some(login_sup),
                    },
                );
            }
        }
        self.terminated_role_sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&sid);
    }

    /// `SET SESSION AUTHORIZATION DEFAULT` / `RESET SESSION
    /// AUTHORIZATION`: restore the authenticated login user with
    /// its FROZEN login `is_superuser` capture (PostgreSQL does
    /// not recompute from the catalog for the DEFAULT form —
    /// measured on PG 18.7 with a mid-session `ALTER ROLE ...
    /// NOSUPERUSER`). Explicitly naming the login user goes
    /// through [`Self::set_session_authorization`] and recomputes.
    pub fn set_session_authorization_default(&self, sid: u64, login_fallback: &str) {
        let sup = self.catalog_is_superuser(login_fallback);
        let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
        match sessions.get_mut(&sid) {
            Some(s) => {
                s.session_user = s.login_user.clone();
                s.current_user = s.login_user.clone();
                s.cached_version = u64::MAX;
                Self::restore_login_guc(s);
            }
            None => {
                sessions.insert(
                    sid,
                    SessionRole {
                        login_user: login_fallback.to_string(),
                        session_user: login_fallback.to_string(),
                        current_user: login_fallback.to_string(),
                        cached_version: u64::MAX,
                        effective: BTreeSet::new(),
                        superuser: false,
                        tx_role_snapshot: None,
                        local_role_saved: None,
                        savepoint_role_snapshots: Vec::new(),
                        guc_superuser: sup,
                        guc_superuser_for: login_fallback.to_string(),
                        session_guc_superuser: Some(sup),
                        login_guc_superuser: Some(sup),
                    },
                );
            }
        }
        self.terminated_role_sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&sid);
    }

    /// `DISCARD ALL` identity reset: restore the authenticated
    /// login identity (both `session_user` and `current_user`)
    /// WITH its frozen login `is_superuser` capture, as
    /// PostgreSQL's `SET SESSION AUTHORIZATION DEFAULT` component
    /// of `DISCARD ALL` does (measured: a mid-session
    /// `ALTER ROLE ... NOSUPERUSER` does not move it). The
    /// session capture is reset to the login capture, so a later
    /// `RESET ROLE` restores the login value, not a stale
    /// pre-DISCARD session value. Invalidating the cached
    /// effective set makes the next statement recompute
    /// privileges from the login user, so enforcement — not only
    /// `current_user` reporting — follows the reset. A session
    /// with no registered entry keeps the bootstrap default.
    pub(crate) fn reset_session_identity_to_login(&self, sid: u64) {
        // DISCARD ALL also forgets this session's set_config values
        // (#176 store); callers are the wire DISCARD ALL arm and the
        // embedded `stmt_discard`.
        self.session_guc_discard(sid);
        let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = sessions.get_mut(&sid) {
            s.session_user = s.login_user.clone();
            s.current_user = s.login_user.clone();
            s.cached_version = u64::MAX;
            Self::restore_login_guc(s);
            s.tx_role_snapshot = None;
            s.local_role_saved = None;
            s.savepoint_role_snapshots.clear();
        }
    }

    /// Called by the explicit-transaction hooks: capture the
    /// identity (users + frozen GUC triple) at `BEGIN` so a
    /// ROLLBACK can revert in-block `SET ROLE` /
    /// `SET SESSION AUTHORIZATION` changes verbatim. The lazy
    /// GUC is materialised first so the capture is never a stale
    /// sentinel.
    pub(crate) fn role_tx_begin(&self, sid: u64) {
        self.session_guc_tx_begin(sid);
        let _ = self.identity_for_session(sid);
        let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = sessions.get_mut(&sid) {
            s.tx_role_snapshot = Some(Self::capture_role_identity(s));
            s.local_role_saved = None;
            s.savepoint_role_snapshots.clear();
        }
    }

    /// COMMIT hook: a `SET LOCAL ROLE` reverts at commit (users
    /// and GUC triple); plain in-block identity changes stand.
    pub(crate) fn role_tx_commit(&self, sid: u64) {
        self.session_guc_tx_commit(sid);
        let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = sessions.get_mut(&sid) {
            if let Some(saved) = s.local_role_saved.take() {
                if s.tx_role_snapshot.is_some() {
                    Self::restore_role_identity(s, &saved);
                }
            }
            s.tx_role_snapshot = None;
            s.savepoint_role_snapshots.clear();
        }
    }

    /// ROLLBACK hook (also the failed-COMMIT path): revert to the
    /// `BEGIN` identity, GUC triple included — verbatim, never a
    /// catalog recomputation at rollback time.
    pub(crate) fn role_tx_rollback(&self, sid: u64) {
        self.session_guc_tx_rollback(sid);
        let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = sessions.get_mut(&sid) {
            if let Some(snap) = s.tx_role_snapshot.take() {
                Self::restore_role_identity(s, &snap);
            }
            s.local_role_saved = None;
            s.savepoint_role_snapshots.clear();
        }
    }

    pub(crate) fn role_savepoint_push(&self, sid: u64, name: &str) {
        self.session_guc_savepoint_push(sid, name);
        let _ = self.identity_for_session(sid);
        let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = sessions.get_mut(&sid) {
            let snap = Self::capture_role_identity(s);
            s.savepoint_role_snapshots
                .push((name.to_string(), snap, s.local_role_saved.clone()));
        }
    }

    pub(crate) fn role_savepoint_release(&self, sid: u64, name: &str) {
        self.session_guc_savepoint_release(sid, name);
        let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = sessions.get_mut(&sid) {
            if let Some(pos) = s
                .savepoint_role_snapshots
                .iter()
                .rposition(|(n, _, _)| n == name)
            {
                s.savepoint_role_snapshots.truncate(pos);
            }
        }
    }

    pub(crate) fn role_savepoint_rollback_to(&self, sid: u64, name: &str) {
        self.session_guc_savepoint_rollback_to(sid, name);
        let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = sessions.get_mut(&sid) {
            if let Some(pos) = s
                .savepoint_role_snapshots
                .iter()
                .rposition(|(n, _, _)| n == name)
            {
                let (_, snap, local) = s.savepoint_role_snapshots[pos].clone();
                Self::restore_role_identity(s, &snap);
                s.local_role_saved = local;
                s.savepoint_role_snapshots.truncate(pos + 1);
            }
        }
    }

    /// Record the pre-change identity for a `SET LOCAL ...`
    /// identity change. Returns false when no transaction block is
    /// open (PostgreSQL: the change has no lasting effect), in
    /// which case the caller applies nothing.
    fn note_local_role_change(&self, sid: u64) -> bool {
        let _ = self.identity_for_session(sid);
        let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
        match sessions.get_mut(&sid) {
            Some(s) if s.tx_role_snapshot.is_some() => {
                if s.local_role_saved.is_none() {
                    s.local_role_saved = Some(Self::capture_role_identity(s));
                }
                true
            }
            _ => false,
        }
    }

    /// Forget a session identity (connection teardown).
    pub fn clear_role_session(&self, sid: u64) {
        self.session_guc_remove(sid);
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
                // Frozen `is_superuser` GUC: recompute only when the
                // current user changed since it was captured (login
                // registration leaves `guc_superuser_for` empty;
                // SET ROLE / SET SESSION AUTHORIZATION change
                // `current_user`). A catalog change alone (ALTER
                // ROLE ... SUPERUSER) must not move it, matching
                // PostgreSQL.
                if s.guc_superuser_for != s.current_user {
                    s.guc_superuser = if cat.roles.contains_key(&s.current_user) {
                        cat.roles.get(&s.current_user).is_some_and(|d| d.superuser)
                    } else {
                        s.current_user == bootstrap
                    };
                    s.guc_superuser_for = s.current_user.clone();
                    // Capture the session-user value the first time a
                    // fresh identity is computed (login / SET SESSION
                    // AUTHORIZATION reset the capture to None, and the
                    // statement-entry snapshot computes it before any
                    // SET ROLE runs). Later SET ROLE recomputations —
                    // including SET ROLE to the session user itself —
                    // must not overwrite it: RESET ROLE restores it.
                    if s.session_guc_superuser.is_none() && s.current_user == s.session_user {
                        s.session_guc_superuser = Some(s.guc_superuser);
                    }
                    // Same for the login capture (entries created
                    // without an eager capture): fill it the first
                    // time the login user itself is computed, and
                    // never overwrite it afterwards. An explicit
                    // `SET SESSION AUTHORIZATION <login>` recomputes
                    // the session capture above but leaves this one
                    // frozen, as PostgreSQL measures.
                    if s.login_guc_superuser.is_none() && s.current_user == s.login_user {
                        s.login_guc_superuser = Some(s.guc_superuser);
                    }
                }
                IdentitySnapshot {
                    login_user: s.login_user.clone(),
                    session_user: s.session_user.clone(),
                    current_user: s.current_user.clone(),
                    effective: s.effective.clone(),
                    superuser: s.superuser,
                    guc_superuser: s.guc_superuser,
                    catalog: cat,
                    bootstrap_user: bootstrap,
                    registered: true,
                }
            }
            None => IdentitySnapshot {
                login_user: bootstrap.clone(),
                session_user: bootstrap.clone(),
                current_user: bootstrap.clone(),
                effective: BTreeSet::new(),
                superuser: true,
                guc_superuser: true,
                catalog: cat,
                bootstrap_user: bootstrap,
                registered: false,
            },
        }
    }

    /// Whether wire-session enforcement applies: roles exist (or the
    /// session is explicitly registered) and the caller is not on the
    /// unregistered embedded path.
    /// Cheap pre-check: enforcement can only bite when the catalog
    /// holds at least one role (R10 speed fix). Callers that would
    /// build an identity snapshot only to gate on
    /// `enforcement_active` must check this FIRST — an empty catalog
    /// makes enforcement inactive for every identity, and the
    /// superuser/no-roles hot path then costs one Arc load.
    pub(crate) fn enforcement_possible(&self) -> bool {
        !self.roles_snapshot_arc().roles.is_empty()
    }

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
        // R10 speed fix: nested statement entry (simple-query path
        // wraps execute_parsed, which also begins) reuses the outer
        // statement's snapshot instead of rebuilding it — same
        // statement-entry snapshot semantics, one build per
        // statement. Catalog mutations cannot interleave inside a
        // single statement execution on this thread.
        if let Some(cur) = identity_snapshot() {
            return Ok(enter_identity_arc(cur));
        }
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
        // Calling a function in `public` needs schema USAGE first
        // (PostgreSQL: 42501 permission denied for schema).
        self.require_schema_usage(ident)?;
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

    /// Schema privilege test against a snapshot: superusers and
    /// the schema owner (the `schema:<name>` owners row, else the
    /// bootstrap user) hold every privilege; explicit grants to
    /// the effective roles or PUBLIC count; USAGE on `public` also
    /// comes from the implicit PUBLIC grant unless revoked.
    pub fn snapshot_has_schema_priv(snap: &IdentitySnapshot, schema: &str, priv_bit: u8) -> bool {
        if snap.superuser {
            return true;
        }
        if schema != PUBLIC_SCHEMA {
            return false;
        }
        let owner = snap
            .catalog
            .owners
            .get(&format!("schema:{schema}"))
            .cloned()
            .unwrap_or_else(|| snap.bootstrap_user.clone());
        if snap.effective.contains(&owner) {
            return true;
        }
        if priv_bit == SCHEMA_PRIV_USAGE && !snap.catalog.schema_public_usage_revoked {
            return true;
        }
        snap.effective
            .iter()
            .chain(std::iter::once(&PUBLIC_GRANTEE.to_string()))
            .any(|g| {
                snap.catalog
                    .schema_grants
                    .get(&(schema.to_string(), g.clone()))
                    .is_some_and(|(bits, _)| bits & priv_bit != 0)
            })
    }

    /// New-object gate for `public`: CREATE on the schema is
    /// required for every creation statement (PostgreSQL 18
    /// default). Existing objects are unaffected.
    pub(crate) fn require_schema_create(&self, ident: &IdentitySnapshot) -> Result<()> {
        if !self.enforcement_active(ident) {
            return Ok(());
        }
        if Self::snapshot_has_schema_priv(ident, PUBLIC_SCHEMA, SCHEMA_PRIV_CREATE) {
            Ok(())
        } else {
            Err(permission_denied("permission denied for schema public"))
        }
    }

    /// USAGE gate for object access in `public`: PostgreSQL refuses
    /// any access to an object in a schema the effective user cannot
    /// use with `42501 permission denied for schema public`, before
    /// the per-object privilege is even consulted. The schema owner
    /// and superusers hold USAGE implicitly (see
    /// `snapshot_has_schema_priv`), and the default catalog state
    /// carries the implicit PUBLIC USAGE grant, so existing data
    /// directories behave exactly as before until an administrator
    /// revokes PUBLIC usage without a replacement grant.
    pub(crate) fn require_schema_usage(&self, ident: &IdentitySnapshot) -> Result<()> {
        if !self.enforcement_active(ident) {
            return Ok(());
        }
        if Self::snapshot_has_schema_priv(ident, PUBLIC_SCHEMA, SCHEMA_PRIV_USAGE) {
            Ok(())
        } else {
            Err(permission_denied("permission denied for schema public"))
        }
    }

    /// USAGE gate for one named object: virtual catalog tables
    /// (`pg_catalog`, `information_schema`) are always usable and
    /// never need schema USAGE.
    pub(crate) fn require_object_schema_usage(
        &self,
        ident: &IdentitySnapshot,
        table: &str,
    ) -> Result<()> {
        if self.is_system_table(table) {
            return Ok(());
        }
        self.require_schema_usage(ident)
    }

    /// LOCK TABLE privilege gate (PostgreSQL 18.7): the requested
    /// mode needs a matching table privilege — ACCESS SHARE accepts
    /// any of SELECT/INSERT/UPDATE/DELETE/TRUNCATE; ROW SHARE and
    /// ROW EXCLUSIVE accept any write privilege (INSERT included);
    /// every stronger mode needs UPDATE, DELETE or TRUNCATE. The
    /// schema USAGE gate runs first, as in PostgreSQL. Missing
    /// tables report 42P01.
    pub fn check_lock_table_privileges(
        &self,
        sid: u64,
        tables: &[String],
        mode: &str,
    ) -> Result<()> {
        let ident = self.identity_for_session(sid);
        if !self.enforcement_active(&ident) {
            return Ok(());
        }
        let normalized: String = mode
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_ascii_uppercase();
        let mask: u8 = match normalized.as_str() {
            "ACCESS SHARE" => PRIV_SELECT | PRIV_INSERT | PRIV_UPDATE | PRIV_DELETE | PRIV_TRUNCATE,
            "ROW SHARE" | "ROW EXCLUSIVE" => {
                PRIV_INSERT | PRIV_UPDATE | PRIV_DELETE | PRIV_TRUNCATE
            }
            _ => PRIV_UPDATE | PRIV_DELETE | PRIV_TRUNCATE,
        };
        for t in tables {
            if self.is_system_table(t) {
                continue;
            }
            self.require_schema_usage(&ident)?;
            if !self.table_exists(t) && !self.view_exists(t) && !self.matview_exists(t) {
                return Err(Error::TableNotFound(t.clone()));
            }
            let ok = [
                PRIV_SELECT,
                PRIV_INSERT,
                PRIV_UPDATE,
                PRIV_DELETE,
                PRIV_TRUNCATE,
            ]
            .iter()
            .filter(|b| mask & **b != 0)
            .any(|b| Self::snapshot_has_table_priv(&ident, t, *b, None));
            if !ok {
                return Err(denied_table(t));
            }
        }
        Ok(())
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
        self.require_object_schema_usage(&ident, table)?;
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
        // Sequence access needs schema USAGE first (42501 schema),
        // ahead of the sequence privilege and the owner bypass for
        // non-schema-owners.
        self.require_schema_usage(ident)?;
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
        tables.iter().all(|t| {
            (self.is_system_table(t)
                || Self::snapshot_has_schema_priv(&ident, PUBLIC_SCHEMA, SCHEMA_PRIV_USAGE))
                && Self::snapshot_has_table_priv(&ident, t, PRIV_SELECT, None)
        })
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

    /// Whether a connection limit applies and is already reached,
    /// counting live sessions plus in-flight login reservations.
    pub fn role_connection_limit_reached(&self, user: &str) -> bool {
        let Some(def) = self.role_def(user) else {
            return false;
        };
        def.connlimit >= 0
            && (self.role_connection_count(user) + self.role_conn_reservation_count(user)) as i64
                >= def.connlimit
    }

    /// Reserved (not yet session-registered) logins for `user`.
    fn role_conn_reservation_count(&self, user: &str) -> usize {
        self.role_conn_reservations
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(user)
            .copied()
            .unwrap_or(0)
    }

    /// Atomically claim a CONNECTION LIMIT slot for a new login
    /// (R5-4): increments the user's reservation count when a limit
    /// applies and is not yet reached (sessions + reservations).
    /// Returns false when the limit is already reached. Callers
    /// must pair a successful reservation with
    /// [`Self::release_role_connection`] — normally by transferring
    /// it to the registered session via
    /// [`Self::register_role_session`]-time release, or on
    /// disconnect/auth failure via an RAII guard.
    pub fn reserve_role_connection(&self, user: &str) -> bool {
        let Some(def) = self.role_def(user) else {
            return true;
        };
        if def.connlimit < 0 {
            return true;
        }
        let mut reservations = self
            .role_conn_reservations
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let reserved = reservations.get(user).copied().unwrap_or(0);
        if (self.role_connection_count(user) + reserved) as i64 >= def.connlimit {
            return false;
        }
        *reservations.entry(user.to_string()).or_insert(0) += 1;
        true
    }

    /// Release one login reservation previously taken with
    /// [`Self::reserve_role_connection`]. Idempotent-safe: releasing
    /// without a matching reservation is a no-op.
    pub fn release_role_connection(&self, user: &str) {
        let mut reservations = self
            .role_conn_reservations
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(v) = reservations.get_mut(user) {
            *v = v.saturating_sub(1);
            if *v == 0 {
                reservations.remove(user);
            }
        }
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

    /// The frozen `is_superuser` GUC value for session `sid` (what
    /// `SHOW is_superuser` reports): the SUPERUSER attribute of the
    /// session's current user captured at its last identity switch,
    /// as in PostgreSQL — not the live enforcement bit.
    pub fn session_is_superuser_guc(&self, sid: u64) -> bool {
        self.identity_for_session(sid).guc_superuser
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
    /// Optimistic snapshot -> mutate -> install (R5-4; replaces the
    /// R4-3 whole-commit `roles_write_lock`).
    ///
    /// The closure runs lock-free on a snapshot clone. Installation
    /// is atomic under a brief `roles_write_lock`: it proceeds only
    /// if the live catalog version still equals the snapshot's,
    /// otherwise the closure is re-run against the fresh snapshot
    /// (closures must therefore be idempotent on a fresh clone —
    /// they only read `cat`/`eng` and insert/replace rows). This
    /// keeps the no-lost-update guarantee while never holding a
    /// lock across validation, hashing, `.roles` fsync, or
    /// WAL/Raft proposal+ack waits, which were the R5-4 stall.
    ///
    /// Returns `(new_catalog, base_catalog, proposal_ticket)`. The
    /// new catalog is already live in memory (optimistic install);
    /// `commit_role_catalog` makes it durable/replicated and rolls
    /// back to `base_catalog` on commit failure. The ticket is
    /// assigned atomically with the install so replicated proposals
    /// can be issued in version order via the sequencer.
    fn mutate_catalog<F>(&self, mut f: F) -> Result<(RoleCatalog, RoleCatalog, u64)>
    where
        F: FnMut(&mut RoleCatalog, &Self) -> Result<()>,
    {
        loop {
            let base = self.roles_snapshot_arc();
            let base_version = base.version;
            let mut cat = (*base).clone();
            // Give mutations based on the virtual bootstrap row a real
            // row to edit only when the statement targets it
            // explicitly - the closure handles that via
            // `ensure_real_role`.
            f(&mut cat, self)?;
            cat.next_oid = cat
                .next_oid
                .max(cat.roles.values().map(|r| r.oid + 1).max().unwrap_or(11));
            cat.version = base_version.wrapping_add(1);
            let _guard = self.roles_write_lock.lock();
            if self.roles_snapshot_arc().version == base_version {
                let ticket = self
                    .roles_ticket
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                    + 1;
                self.install_in_memory(cat.clone());
                return Ok((cat, (*base).clone(), ticket));
            }
            // Lost the race: re-run the closure on the fresh snapshot.
        }
    }

    /// Roll back an optimistic install after a failed replicated
    /// commit (R5-4): restore `base` only if our version is still
    /// live (a later mutation may already have chained onto it, in
    /// which case the change rides along — the client saw an error,
    /// a deviation confined to the cancel/error race).
    pub(crate) fn rollback_role_install(&self, base: &RoleCatalog, failed_version: u64) {
        let _guard = self.roles_write_lock.lock();
        if self.roles_snapshot_arc().version == failed_version {
            self.install_in_memory(base.clone());
            let mut st = self.commit_state();
            if st.persisted_version == failed_version {
                st.persisted_version = base.version;
            }
            // R8 persist-injection finding: the rollback rewinds the
            // catalog version, so the next mutation reuses
            // `failed_version`. The stale persist_error recorded for
            // that version must be dropped here, otherwise
            // persist_roles_coalesced short-circuits every later
            // commit at the reused version without ever retrying
            // the write (permanent wedge after one .roles failure).
            if st
                .persist_error
                .as_ref()
                .is_some_and(|(v, _)| *v == failed_version)
            {
                st.persist_error = None;
            }
            if st
                .pending
                .as_ref()
                .is_some_and(|p| p.version == failed_version)
            {
                st.pending = None;
            }
            self.roles_commit_cond.notify_all();
        } else {
            // Chained case (roles7 note): a later mutation installed
            // on top of the failed one, so rolling back to `base`
            // would clobber a mutation whose client may already have
            // been acked. The failed change therefore rides along
            // in memory (and in any later committed snapshot) even
            // though its client saw an error — the documented
            // deviation, now logged instead of silent. On the
            // replicated path the failed snapshot is also already
            // in the WAL ahead of the chained one (ticket order),
            // so this matches apply order on every node.
            eprintln!(
                "[esuyo] WARNING: role catalog rollback of version {failed_version} skipped: \
                 a later mutation (version {}) chained onto it; the failed change rides along",
                self.roles_snapshot_arc().version
            );
        }
    }

    /// Wait for this mutation's replicated-proposal turn (R5-4
    /// sequencer). Returns a guard that advances the turn on drop,
    /// whatever the proposal outcome. If the wait is cancelled, the
    /// ticket is marked abandoned instead so later tickets proceed.
    pub(crate) fn wait_roles_proposal_turn(
        &self,
        ticket: u64,
        cancel: Option<&crate::sql::cancel::CancelToken>,
    ) -> Result<RolesProposalGuard<'_>> {
        let mut st = self.commit_state();
        if st.next_proposal_ticket == 0 {
            st.next_proposal_ticket = 1;
        }
        loop {
            Self::advance_roles_turn_locked(&mut st);
            if st.next_proposal_ticket >= ticket {
                return Ok(RolesProposalGuard {
                    engine: self,
                    ticket,
                    active: true,
                });
            }
            if let Err(e) = crate::sql::exec::check_token_pub(cancel) {
                st.abandoned_tickets.insert(ticket);
                Self::advance_roles_turn_locked(&mut st);
                self.roles_commit_cond.notify_all();
                return Err(e);
            }
            let (st2, _) = self
                .roles_commit_cond
                .wait_timeout(st, Duration::from_millis(5))
                .unwrap_or_else(|p| p.into_inner());
            st = st2;
        }
    }

    /// Advance the proposal turn past completed/abandoned tickets.
    fn advance_roles_turn_locked(st: &mut RolesCommitState) {
        if st.next_proposal_ticket == 0 {
            st.next_proposal_ticket = 1;
        }
        while st.abandoned_tickets.remove(&st.next_proposal_ticket) {
            st.next_proposal_ticket = st.next_proposal_ticket.wrapping_add(1);
            if st.next_proposal_ticket == 0 {
                st.next_proposal_ticket = 1;
            }
        }
    }

    /// Mark a held proposal turn finished and wake the next ticket.
    pub(crate) fn finish_roles_proposal_turn(&self, ticket: u64) {
        let mut st = self.commit_state();
        if st.next_proposal_ticket == ticket {
            st.next_proposal_ticket = ticket.wrapping_add(1);
            if st.next_proposal_ticket == 0 {
                st.next_proposal_ticket = 1;
            }
            Self::advance_roles_turn_locked(&mut st);
        } else {
            st.abandoned_tickets.insert(ticket);
            Self::advance_roles_turn_locked(&mut st);
        }
        self.roles_commit_cond.notify_all();
    }

    fn ensure_real_role(&self, cat: &mut RoleCatalog, name: &str) -> Result<RoleDef> {
        if let Some(r) = cat.roles.get(name) {
            return Ok(r.clone());
        }
        if name == self.bootstrap_user_name() {
            // R9-1: the materialised row carries the configured
            // bootstrap verifiers (when the wire server supplied
            // them), so a non-password ALTER ROLE on the virtual
            // bootstrap does not strand the configured login.
            let r = self.synth_bootstrap_def(name);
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
                // CREATEROLE may administer non-superuser roles. The
                // target check uses the EFFECTIVE role definition
                // (R8-1): the virtual bootstrap superuser has no
                // catalog row until materialized, so a raw
                // `catalog.roles.get(target)` misses it and used to
                // let CREATEROLE alter/drop/rename the bootstrap
                // superuser. A nonexistent target still passes here
                // and is refused as UndefinedRole downstream.
                return self
                    .role_def_in(&ident.catalog, target)
                    .is_none_or(|t| !t.superuser);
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
        // R9 speed fix: decide from the first two words only. The
        // previous version lexed the whole statement (and built an
        // identity snapshot) for EVERY statement, including plain
        // INSERT ... VALUES with thousands of literal tokens, before
        // the fast-insert path ran — an O(statement-text) tax on
        // every superuser statement. Full lex + identity are now
        // paid only by actual role/grant/owner statements.
        let (first, second) = first_two_words(sql);
        if first.is_empty() {
            return None;
        }
        let is_role_stmt = (first == "create"
            && (second == "role" || second == "user" || second == "sequence"))
            || (first == "alter" && (second == "role" || second == "user"))
            || (first == "drop" && (second == "role" || second == "user" || second == "sequence"))
            || first == "grant"
            || first == "revoke"
            || (first == "set" && (second == "role" || second == "session"))
            || (first == "set" && second == "local" && set_local_role_sql(sql))
            || (first == "reset" && (second == "role" || second == "session"))
            || first == "discard"
            || (first == "alter" && second == "default");
        // Internal gateway channel: SELECT esuyo_role_verifier('x')
        if !is_role_stmt {
            if first == "select" && second == "esuyo_role_verifier" {
                let toks = lex(sql);
                let ident = self.session_identity_for(None);
                if let Some(res) = self.try_internal_role_query(&toks, &ident) {
                    return Some(res);
                }
            }
            // ALTER TABLE|VIEW|SEQUENCE|FUNCTION ... OWNER TO (also
            // handled here so the planner never sees the unsupported
            // form). R5-2: ALTER VIEW OWNER TO was missing, which
            // made the view owner-rights model untestable via the
            // supported path.
            if first == "alter"
                && matches!(second.as_str(), "table" | "view" | "sequence" | "function")
            {
                let toks = lex(sql);
                let ident = self.session_identity_for(None);
                if let Some(res) = self.try_alter_object_owner(&second, &toks, &ident, cancel) {
                    return Some(res);
                }
            }
            return None;
        }
        // R10 (F2): catalog-mutating role DDL inside an explicit
        // transaction block cannot stage (the role catalog commits
        // immediately), so — exactly like non-transactional
        // statements in explicit_tx — publish any staged rows
        // first, queue a WARNING that the DDL is not covered by
        // the block, and record the effect for the ROLLBACK recap.
        // SET/RESET ROLE are session-local state and keep their
        // existing (transactional-session) handling. As with the
        // ALTER TABLE extras path, publish happens before dispatch
        // runs its own permission checks.
        let ddl_what = match (first.as_str(), second.as_str()) {
            ("create", "role" | "user") => Some("CREATE ROLE"),
            ("create", "sequence") => Some("CREATE SEQUENCE"),
            ("alter", "role" | "user") => Some("ALTER ROLE"),
            ("alter", "default") => Some("ALTER DEFAULT PRIVILEGES"),
            ("drop", "role" | "user") => Some("DROP ROLE"),
            ("drop", "sequence") => Some("DROP SEQUENCE"),
            ("grant", _) => Some("GRANT"),
            ("revoke", _) => Some("REVOKE"),
            _ => None,
        };
        if let Some(what) = ddl_what {
            if self.explicit_tx_is_active_current() {
                let sid = crate::sql::sequences::current_session_id();
                if let Err(e) = self.explicit_tx_non_tx_statement(sid, what, cancel) {
                    return Some(Err(e));
                }
            }
        }
        let toks = lex(sql);
        let ident = self.session_identity_for(None);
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

    /// `ALTER TABLE|VIEW|SEQUENCE|FUNCTION [IF EXISTS] <name>
    /// [(argtypes)] OWNER TO <role>` with PostgreSQL semantics
    /// (R5-2): the caller must own the object (or be superuser) and
    /// be able to SET ROLE to the new owner; the new owner must
    /// exist. Replicated and persisted through the shared
    /// role-catalog commit. Returns `None` for non-OWNER forms so
    /// the planner keeps handling (or refusing) them as before.
    fn try_alter_object_owner(
        &self,
        kind: &str,
        toks: &[Tok],
        ident: &IdentitySnapshot,
        cancel: Option<&crate::sql::cancel::CancelToken>,
    ) -> Option<Result<QueryResult>> {
        let mut cur = Cursor::new(toks);
        cur.eat_word("alter");
        cur.eat_word(kind);
        // optional IF EXISTS
        let if_exists = if cur.eat_word("if") {
            cur.eat_word("exists");
            true
        } else {
            false
        };
        let name = cur.object_name()?;
        if kind == "function" && cur.eat_sym('(') {
            // Skip the (unused for ownership) argument-type list.
            let mut depth = 1i32;
            while depth > 0 {
                match cur.next() {
                    Some(Tok::Sym('(')) => depth += 1,
                    Some(Tok::Sym(')')) => depth -= 1,
                    Some(_) => {}
                    None => {
                        return Some(Err(parse_error(
                            "unterminated argument list in ALTER FUNCTION",
                        )))
                    }
                }
            }
        }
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
            return Some(Err(parse_error(format!(
                "unexpected trailing tokens in ALTER {} OWNER TO",
                kind.to_ascii_uppercase()
            ))));
        }
        // R10 (F2): ownership lives in the role catalog, which
        // commits immediately — same publish-first + WARNING +
        // ROLLBACK-recap treatment as role DDL (see
        // try_role_statement). Only genuine OWNER TO forms reach
        // here; other ALTER forms returned None above.
        if self.explicit_tx_is_active_current() {
            let sid = crate::sql::sequences::current_session_id();
            let what = format!("ALTER {} OWNER TO", kind.to_ascii_uppercase());
            if let Err(e) = self.explicit_tx_non_tx_statement(sid, &what, cancel) {
                return Some(Err(e));
            }
        }
        let tag = format!("ALTER {}", kind.to_ascii_uppercase());
        let exists = match kind {
            "table" => self.table_exists(&name),
            "view" => self.view_exists(&name),
            "sequence" => self.roles_snapshot().sequences.contains_key(&name),
            _ => !self.user_functions_named(&name).is_empty(),
        };
        if !exists {
            if if_exists {
                return Some(command(&tag));
            }
            return Some(Err(match kind {
                "function" => Error::UndefinedFunction(name.clone()),
                _ => Error::TableNotFound(name.clone()),
            }));
        }
        if self.role_def(&new_owner).is_none() {
            return Some(Err(Error::UndefinedRole(new_owner.clone())));
        }
        let key = if kind == "function" {
            format!("func:{name}")
        } else {
            name.clone()
        };
        if let Err(e) = self.require_owner(ident, &key, &name) {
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
        match self.mutate_catalog(|cat, _eng| {
            cat.owners.insert(key.clone(), new_owner.clone());
            Ok(())
        }) {
            Ok((cat, base, ticket)) => Some(crate::sql::exec::commit_role_catalog(
                self, cat, &base, ticket, &tag, cancel,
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
            Some(Tok::Word(w)) if w == "discard" => self.stmt_discard(&mut cur),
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
            Some(Some(pw)) => verifiers_for_role_password(pw, &name)?,
            _ => (String::new(), String::new()),
        };
        let (cat, base, ticket) = self.mutate_catalog(|cat, eng| {
            for r in &opts.in_role {
                // R8-1: resolve IN ROLE targets through the effective
                // role definition, not the raw catalog: the virtual
                // bootstrap superuser exists (as a superuser) even
                // without a catalog row. A non-superuser may not make
                // a new role a member of a superuser role (that is a
                // SET ROLE escalation path), and an unknown target is
                // UndefinedRole as before.
                match eng.role_def_in(cat, r) {
                    None => {
                        if r != &name {
                            return Err(Error::UndefinedRole(r.clone()));
                        }
                    }
                    Some(def) => {
                        if def.superuser && !ident.superuser {
                            return Err(permission_denied(format!(
                                "must be superuser to create a role in superuser role \"{r}\""
                            )));
                        }
                    }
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
        crate::sql::exec::commit_role_catalog(self, cat, &base, ticket, "CREATE ROLE", cancel)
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
            let (cat, base, ticket) = self.mutate_catalog(|cat, eng| {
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
                let scg: Vec<((String, String), (u8, bool))> = cat
                    .schema_grants
                    .iter()
                    .filter(|((_, g), _)| g == &name)
                    .map(|(k, v)| (k.clone(), *v))
                    .collect();
                for ((s, _), v) in scg {
                    cat.schema_grants.remove(&(s.clone(), name.clone()));
                    cat.schema_grants.insert((s, new_name.clone()), v);
                }
                let scgg: Vec<GrantorRec3> = cat
                    .schema_grant_grantors
                    .iter()
                    .filter(|((_, g, gr), _)| g == &name || gr == &name)
                    .map(|(k, v)| (k.clone(), *v))
                    .collect();
                for ((s, g, gr), v) in scgg {
                    cat.schema_grant_grantors
                        .remove(&(s.clone(), g.clone(), gr.clone()));
                    cat.schema_grant_grantors.insert(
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
                    if s.guc_superuser_for == name {
                        s.guc_superuser_for = new_name.clone();
                    }
                    s.cached_version = u64::MAX;
                }
            }
            return crate::sql::exec::commit_role_catalog(
                self,
                cat,
                &base,
                ticket,
                "ALTER ROLE",
                cancel,
            );
        }
        // SET / RESET configuration forms: accepted as no-ops
        // (documented; role config storage is out of scope), but
        // only for oneself / superuser / role admins (R6-4 — these
        // previously acked for any login role before any check).
        if matches!(cur.peek_word(), Some("set") | Some("reset")) {
            if self.enforcement_active(ident)
                && !ident.superuser
                && ident.current_user != name
                && !self.can_admin_role(ident, &name)
            {
                return Err(permission_denied(
                    "must be superuser (or the role itself) to alter a role",
                ));
            }
            // Safety ceiling: a non-superuser may not raise/disable
            // the operator per-statement memory budget through
            // ALTER ROLE ... SET either (PostgreSQL SUSET rule,
            // 42501), even though the SET form is stored nowhere
            // today. RESET (restore the default) stays allowed.
            if cur.peek_word() == Some("set") && !ident.superuser {
                let rest = &cur.toks[cur.pos..];
                for (i, tok) in rest.iter().enumerate() {
                    let is_name = matches!(tok, Tok::Word(w) | Tok::Ident(w)
                        if w.eq_ignore_ascii_case("esuyo_query_memory_limit"));
                    if !is_name {
                        continue;
                    }
                    let mut j = i + 1;
                    match rest.get(j) {
                        Some(Tok::Sym('=')) => j += 1,
                        Some(Tok::Word(w)) if w == "to" => j += 1,
                        _ => {}
                    }
                    let value = match rest.get(j) {
                        Some(Tok::Str(s)) => Some(s.clone()),
                        Some(Tok::Word(w)) => Some(w.clone()),
                        _ => None,
                    };
                    let operator = self.options.query_memory_limit_bytes;
                    let raises = operator > 0
                        && value.as_deref().is_some_and(|v| {
                            !v.eq_ignore_ascii_case("default")
                                && match crate::sql::mem_budget::parse_limit(v) {
                                    Some(0) => true,
                                    Some(parsed) => parsed > operator,
                                    None => false,
                                }
                        });
                    if raises {
                        return Err(permission_denied(
                            "permission denied to set parameter \"esuyo_query_memory_limit\"",
                        ));
                    }
                }
            }
            // #318: the two idle-timeout GUCs ARE stored (as ROLEGUC
            // catalog rows) and seeded into new wire sessions, unlike
            // the general no-op above. Forms: `SET <guc> [=|TO]
            // <value|DEFAULT>`, `RESET <guc>|ALL`. Anything else
            // (other names, extra tokens, unknown role) keeps the
            // historic accepted no-op.
            {
                const IDLE_GUCS: [&str; 2] = [
                    "idle_in_transaction_session_timeout",
                    "idle_session_timeout",
                ];
                let is_set = cur.peek_word() == Some("set");
                let mut probe = Cursor {
                    toks: cur.toks,
                    pos: cur.pos,
                };
                probe.eat_word(if is_set { "set" } else { "reset" });
                // action: (guc names to touch, Some(value)=set / None=remove)
                let action: Option<(Vec<&'static str>, Option<String>)> = (|| {
                    let gname = probe.ident()?.to_ascii_lowercase();
                    if !is_set && gname == "all" {
                        return probe.at_end().then_some((IDLE_GUCS.to_vec(), None));
                    }
                    let guc = IDLE_GUCS.iter().find(|g| **g == gname)?;
                    if !is_set {
                        return probe.at_end().then_some((vec![guc], None));
                    }
                    probe.eat_word("to");
                    probe.eat_sym('=');
                    let value = match probe.next()? {
                        Tok::Word(w) | Tok::Ident(w) | Tok::Str(w) => w,
                        Tok::Sym(_) => return None,
                    };
                    if !probe.at_end() || value.is_empty() || value.contains(['\t', '\n', '\r']) {
                        return None;
                    }
                    if value.eq_ignore_ascii_case("default") {
                        Some((vec![guc], None))
                    } else {
                        Some((vec![guc], Some(value)))
                    }
                })();
                if let Some((gucs, value)) = action {
                    if self.role_def(&name).is_some() || name == ident.bootstrap_user {
                        // #345: ALTER ROLE shares the canonical
                        // store: validate + canonicalise before
                        // storing (22023 via InvalidParameterValue).
                        let value = match &value {
                            Some(v) => Some(
                                self.canonical_idle_timeout_value(v).map_err(|e| {
                                    use crate::sql::session_guc::IdleTimeoutValueError as E;
                                    let gname = gucs[0];
                                    Error::InvalidParameterValue(match e {
                                        E::Invalid => format!(
                                            "invalid value for parameter \"{gname}\": \"{v}\""
                                        ),
                                        E::OutOfRange(ms) => format!(
                                            "{ms} ms is outside the valid range for parameter \"{gname}\" (0 .. 2147483647)"
                                        ),
                                    })
                                })?,
                            ),
                            None => None,
                        };
                        let (cat, base, ticket) = self.mutate_catalog(|cat, eng| {
                            // ensure_real_role returns a clone: mutate
                            // it, then re-insert (the rename pattern).
                            let mut role = eng.ensure_real_role(cat, &name)?;
                            for g in &gucs {
                                match &value {
                                    Some(v) => {
                                        role.gucs.insert(g.to_string(), v.clone());
                                    }
                                    None => {
                                        role.gucs.remove(*g);
                                    }
                                }
                            }
                            cat.roles.insert(name.clone(), role);
                            Ok(())
                        })?;
                        return crate::sql::exec::commit_role_catalog(
                            self,
                            cat,
                            &base,
                            ticket,
                            "ALTER ROLE",
                            cancel,
                        );
                    }
                }
            }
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
            Some(Some(pw)) => verifiers_for_role_password(pw, &name)?,
            _ => (String::new(), String::new()),
        };
        let has_password_opt = opts.password.is_some();
        let (cat, base, ticket) = self.mutate_catalog(|cat, eng| {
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
        crate::sql::exec::commit_role_catalog(self, cat, &base, ticket, "ALTER ROLE", cancel)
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
        let (cat, base, ticket) = self.mutate_catalog(|cat, eng| {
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
                cat.schema_grants.retain(|(_, g), _| g != name);
                cat.schema_grant_grantors
                    .retain(|(_, g, gr), _| g != name && gr != name);
                cat.default_privs.retain(|(c, g), _| c != name && g != name);
            }
            Ok(())
        })?;
        crate::sql::exec::commit_role_catalog(self, cat, &base, ticket, "DROP ROLE", cancel)
    }

    fn stmt_set_role(&self, cur: &mut Cursor, ident: &IdentitySnapshot) -> Result<QueryResult> {
        cur.eat_word("set");
        // `SET LOCAL ROLE` / `SET SESSION ROLE` (PostgreSQL: the
        // SESSION form is a synonym for plain `SET ROLE`).
        let local = cur.eat_word("local");
        let session_kw = cur.eat_word("session");
        if session_kw && cur.peek_word() != Some("role") {
            if !cur.eat_word("authorization") {
                return Err(parse_error("expected AUTHORIZATION after SET SESSION"));
            }
            // SET SESSION AUTHORIZATION user | DEFAULT. DEFAULT
            // restores the authenticated login user (PostgreSQL),
            // not the current session_user, which a previous
            // superuser switch may have changed. The FLOOR form
            // additionally rebases the login user (see
            // `set_session_authorization_floored`); it is refused
            // unless the current session identity is superuser,
            // so a switched-to (non-superuser) session can never
            // move its own floor.
            let floored = cur.eat_word("floor");
            let mut is_default_form = false;
            let target = if cur.eat_word("default") {
                if floored {
                    return Err(parse_error(
                        "SET SESSION AUTHORIZATION FLOOR requires a user name",
                    ));
                }
                is_default_form = true;
                ident.login_user.clone()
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
            // one's own name is allowed for any role (A2), as is
            // switching back to the authenticated login user (how a
            // session a superuser switched to another role regains
            // its login identity); anything else requires superuser.
            if self.role_def(&target).is_none() && target != ident.bootstrap_user {
                return Err(Error::InvalidParameterValue(format!(
                    "role \"{target}\" does not exist"
                )));
            }
            if floored && !ident.superuser {
                return Err(permission_denied(
                    "permission denied to set the session authorization floor",
                ));
            }
            // PostgreSQL also allows naming the current user (a
            // session that SET ROLE'd to `plain` may set its
            // session authorization to `plain`).
            if self.enforcement_active(ident)
                && !ident.superuser
                && target != ident.session_user
                && target != ident.login_user
                && target != ident.current_user
            {
                return Err(permission_denied(format!(
                    "permission denied to set session authorization \"{target}\""
                )));
            }
            let sid = crate::sql::sequences::current_session_id();
            if local {
                if floored {
                    return Err(parse_error(
                        "SET LOCAL SESSION AUTHORIZATION FLOOR is not supported",
                    ));
                }
                // Outside a transaction block a LOCAL change has no
                // lasting effect (PostgreSQL warns and applies
                // nothing that survives the statement).
                if !self.note_local_role_change(sid) {
                    return command("SET");
                }
            }
            if floored {
                self.set_session_authorization_floored(sid, &target);
            } else if is_default_form {
                self.set_session_authorization_default(sid, &ident.login_user);
            } else {
                self.set_session_authorization(sid, &target, &ident.login_user);
            }
            return command("SET");
        }
        if !cur.eat_word("role") {
            // SET <other GUC> is handled by the pg layer / planner.
            return Err(parse_error("unsupported SET form in role handling"));
        }
        // PostgreSQL accepts only NONE here (`SET ROLE DEFAULT` is
        // a syntax error, 42601, measured on PG 18.7).
        if cur.peek_word() == Some("default") {
            return Err(parse_error("syntax error at or near \"DEFAULT\""));
        }
        let target: Option<String> = if cur.eat_word("none") {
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
                login_user: ident.login_user.clone(),
                session_user: ident.session_user.clone(),
                current_user: ident.session_user.clone(),
                cached_version: u64::MAX,
                effective: BTreeSet::new(),
                superuser: false,
                tx_role_snapshot: None,
                local_role_saved: None,
                savepoint_role_snapshots: Vec::new(),
                guc_superuser: false,
                guc_superuser_for: String::new(),
                session_guc_superuser: None,
                login_guc_superuser: None,
            });
        }
        match target {
            None => {
                if local && !self.note_local_role_change(sid) {
                    return command("SET");
                }
                let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(s) = sessions.get_mut(&sid) {
                    s.current_user = s.session_user.clone();
                    s.cached_version = u64::MAX;
                    Self::restore_session_guc(s);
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
                // Naming the already-current role is always allowed
                // (PostgreSQL no-op), membership or not.
                if self.enforcement_active(ident)
                    && !ident.superuser
                    && t != ident.current_user
                    && !ident
                        .catalog
                        .is_member_of_any_inherit(&ident.session_user, &t)
                {
                    return Err(permission_denied(format!(
                        "permission denied to set role \"{t}\""
                    )));
                }
                if local && !self.note_local_role_change(sid) {
                    return command("SET");
                }
                // PostgreSQL recomputes `is_superuser` on every
                // SET ROLE, even to the same user — captured NOW,
                // at the switch moment, so an intervening ALTER
                // ROLE before the next statement cannot move it.
                // The session capture is left untouched (RESET
                // ROLE restores it), except filling it when it
                // was never captured and the target IS the
                // session user.
                let sup = self.catalog_is_superuser(&t);
                let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(s) = sessions.get_mut(&sid) {
                    let is_session_user = t == s.session_user;
                    s.current_user = t;
                    s.cached_version = u64::MAX;
                    s.guc_superuser = sup;
                    s.guc_superuser_for = s.current_user.clone();
                    if is_session_user && s.session_guc_superuser.is_none() {
                        s.session_guc_superuser = Some(sup);
                    }
                }
            }
        }
        command("SET")
    }

    fn stmt_reset_role(&self, cur: &mut Cursor, ident: &IdentitySnapshot) -> Result<QueryResult> {
        cur.eat_word("reset");
        if cur.eat_word("session") {
            // RESET SESSION AUTHORIZATION: restore the authenticated
            // login user (PostgreSQL; equivalent to
            // SET SESSION AUTHORIZATION DEFAULT). Always allowed:
            // it can only regain the identity this connection
            // authenticated as, never escalate.
            if !cur.eat_word("authorization") {
                return Err(parse_error("expected AUTHORIZATION after RESET SESSION"));
            }
            if !cur.at_end() {
                return Err(parse_error(
                    "unexpected tokens in RESET SESSION AUTHORIZATION",
                ));
            }
            let sid = crate::sql::sequences::current_session_id();
            let login = ident.login_user.clone();
            self.set_session_authorization_default(sid, &login);
            return command("RESET");
        }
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
                Self::restore_session_guc(s);
            }
            None => {
                // No registered session: nothing to reset.
                let _ = ident;
            }
        }
        command("RESET")
    }

    /// `DISCARD ALL` (embedded path; the wire layer intercepts it
    /// earlier and applies the same identity reset alongside its
    /// session-param clearing) and the `DISCARD TEMP|PLANS|
    /// SEQUENCES` forms, which leave identity unchanged.
    fn stmt_discard(&self, cur: &mut Cursor) -> Result<QueryResult> {
        cur.eat_word("discard");
        if cur.eat_word("all") {
            if !cur.at_end() {
                return Err(parse_error("unexpected tokens in DISCARD ALL"));
            }
            if self.explicit_tx_is_active_current() {
                return Err(Error::InExplicitTransaction(
                    "DISCARD ALL cannot run inside a transaction block".to_string(),
                ));
            }
            let sid = crate::sql::sequences::current_session_id();
            self.reset_session_identity_to_login(sid);
            // Sequence component (#167): currval/lastval become
            // undefined in this session again, as in PostgreSQL.
            self.sequences().clear_session_state(sid);
            return command("DISCARD ALL");
        }
        for kw in ["temp", "plans", "sequences"] {
            if cur.eat_word(kw) {
                if !cur.at_end() {
                    return Err(parse_error("unexpected tokens in DISCARD statement"));
                }
                if kw == "sequences" {
                    let sid = crate::sql::sequences::current_session_id();
                    self.sequences().clear_session_state(sid);
                }
                return command(&format!("DISCARD {}", kw.to_ascii_uppercase()));
            }
        }
        Err(parse_error(
            "expected ALL, TEMP, PLANS or SEQUENCES after DISCARD",
        ))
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
            || matches!(first_word.as_str(), "all" | "usage" | "execute" | "create");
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
        // ON SCHEMA form (CREATE/USAGE privileges).
        let is_schema = {
            let mut found = false;
            let mut i = cur.pos;
            while i < cur.toks.len() {
                if matches!(cur.toks.get(i), Some(Tok::Word(w)) if w == "on")
                    && matches!(cur.toks.get(i + 1), Some(Tok::Word(w)) if w == "schema")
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
        if is_schema {
            return self.stmt_grant_schema(cur, ident, cancel, revoke, grant_option_for);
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
            self.require_object_schema_usage(ident, t)?;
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
        let (cat, base, ticket) = self.mutate_catalog(|cat, _eng| {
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
        crate::sql::exec::commit_role_catalog(self, cat, &base, ticket, tag, cancel)
    }

    /// `GRANT/REVOKE (CREATE|USAGE|ALL) ON SCHEMA public TO/FROM ...`
    /// Granting needs schema ownership/superuser or the privilege
    /// WITH GRANT OPTION; revoking additionally allows the record's
    /// own grantor. REVOKE follows RESTRICT/CASCADE over the
    /// grantor records, like table grants.
    fn stmt_grant_schema(
        &self,
        cur: &mut Cursor,
        ident: &IdentitySnapshot,
        cancel: Option<&crate::sql::cancel::CancelToken>,
        revoke: bool,
        grant_option_for: bool,
    ) -> Result<QueryResult> {
        let mut bits = 0u8;
        loop {
            let w = cur
                .peek_word()
                .map(str::to_string)
                .ok_or_else(|| parse_error("expected schema privilege name"))?;
            if w == "all" {
                cur.pos += 1;
                cur.eat_word("privileges");
                bits |= SCHEMA_PRIV_ALL;
            } else if w == "create" {
                cur.pos += 1;
                bits |= SCHEMA_PRIV_CREATE;
            } else if w == "usage" {
                cur.pos += 1;
                bits |= SCHEMA_PRIV_USAGE;
            } else {
                return Err(parse_error(format!("unknown schema privilege {w:?}")));
            }
            if !cur.eat_sym(',') {
                break;
            }
        }
        if !cur.eat_word("on") {
            return Err(parse_error("expected ON in GRANT/REVOKE"));
        }
        if !cur.eat_word("schema") {
            return Err(parse_error("expected SCHEMA after ON"));
        }
        let schema = cur
            .ident()
            .ok_or_else(|| parse_error("expected schema name"))?;
        if schema != PUBLIC_SCHEMA {
            return Err(parse_error(format!(
                "unsupported schema {schema:?} (only public)"
            )));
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
                "unexpected trailing tokens in GRANT/REVOKE ON SCHEMA",
            ));
        }
        for g in &grantees {
            if g != PUBLIC_GRANTEE && self.role_def(g).is_none() {
                return Err(Error::UndefinedRole(g.clone()));
            }
        }
        let owner = ident
            .catalog
            .owners
            .get(&format!("schema:{schema}"))
            .cloned()
            .unwrap_or_else(|| ident.bootstrap_user.clone());
        let executor_all = ident.superuser || ident.effective.contains(&owner);
        if self.enforcement_active(ident) && !executor_all {
            let has_go = ident.effective.iter().any(|g| {
                ident
                    .catalog
                    .schema_grants
                    .get(&(schema.clone(), g.clone()))
                    .is_some_and(|(have, go)| *go && (have & bits) == bits)
            });
            let is_grantor = revoke
                && ident.catalog.schema_grant_grantors.iter().any(
                    |((s, grantee, grantor), (b, _))| {
                        s == &schema
                            && grantor == &ident.current_user
                            && grantees.contains(grantee)
                            && (b & bits) == bits
                    },
                );
            if !has_go && !is_grantor {
                return Err(permission_denied("permission denied for schema public"));
            }
        }
        let executor = ident.current_user.clone();
        let schema_key = schema.clone();
        let (cat, base, ticket) = self.mutate_catalog(|cat, _eng| {
            for g in &grantees {
                if revoke {
                    cat.revoke_schema_grant_cascade(
                        &schema_key,
                        g,
                        bits,
                        grant_option_for,
                        cascade,
                        executor_all,
                        &executor,
                    )?;
                    if g == PUBLIC_GRANTEE && !grant_option_for && bits & SCHEMA_PRIV_USAGE != 0 {
                        cat.schema_public_usage_revoked = true;
                    }
                } else {
                    if g == PUBLIC_GRANTEE && bits & SCHEMA_PRIV_USAGE != 0 {
                        cat.schema_public_usage_revoked = false;
                    }
                    let entry = cat
                        .schema_grants
                        .entry((schema_key.clone(), g.clone()))
                        .or_insert((0, false));
                    entry.0 |= bits;
                    if with_grant_option {
                        entry.1 = true;
                    }
                    let rec = cat
                        .schema_grant_grantors
                        .entry((schema_key.clone(), g.clone(), executor.clone()))
                        .or_insert((0, false));
                    rec.0 |= bits;
                    if with_grant_option {
                        rec.1 = true;
                    }
                }
            }
            if revoke {
                cat.schema_grants.retain(|_, (b, go)| *b != 0 || *go);
            }
            Ok(())
        })?;
        let tag = if revoke { "REVOKE" } else { "GRANT" };
        crate::sql::exec::commit_role_catalog(self, cat, &base, ticket, tag, cancel)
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
                // R8-1: CREATEROLE alone must not confer membership in
                // a superuser role (checked on the effective def, so
                // the virtual bootstrap superuser counts). Only an
                // ADMIN OPTION holder (or a superuser, handled above)
                // may grant/revoke a superuser role's membership.
                let target_super = self
                    .role_def_in(&ident.catalog, r)
                    .is_some_and(|d| d.superuser);
                if !admin.contains(r) && (!createrole || target_super) {
                    return Err(permission_denied(format!(
                        "must be superuser to grant role \"{r}\""
                    )));
                }
            }
        }
        let executor = ident.current_user.clone();
        let (cat, base, ticket) = self.mutate_catalog(|cat, eng| {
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
                    // virtual bootstrap role (with the configured
                    // verifiers when known — R9-1).
                    if !cat.roles.contains_key(m) {
                        let def = if m == &ident.bootstrap_user {
                            eng.synth_bootstrap_def(m)
                        } else {
                            let mut def = RoleDef::new(10, m);
                            def.login = true;
                            def
                        };
                        cat.roles.insert(m.clone(), def);
                    }
                }
            }
            Ok(())
        })?;
        let tag = if revoke { "REVOKE ROLE" } else { "GRANT ROLE" };
        crate::sql::exec::commit_role_catalog(self, cat, &base, ticket, tag, cancel)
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
            self.require_schema_usage(ident)?;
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
        let (cat, base, ticket) = self.mutate_catalog(|cat, _eng| {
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
        crate::sql::exec::commit_role_catalog(self, cat, &base, ticket, tag, cancel)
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
        self.require_schema_usage(ident)?;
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
        let (cat, base, ticket) = self.mutate_catalog(|cat, _eng| {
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
        crate::sql::exec::commit_role_catalog(self, cat, &base, ticket, tag, cancel)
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
        // PostgreSQL checks schema CREATE before existence (an
        // IF NOT EXISTS no-op still needs the privilege).
        self.require_schema_create(ident)?;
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
        let (cat, base, ticket) = self.mutate_catalog(|cat, _eng| {
            cat.sequences.insert(def.name.clone(), def.clone());
            cat.owners.insert(name.clone(), owner.clone());
            Ok(())
        })?;
        crate::sql::exec::commit_role_catalog(self, cat, &base, ticket, "CREATE SEQUENCE", cancel)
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
            self.require_schema_usage(ident)?;
            self.require_owner(ident, n, n)?;
        }
        let (cat, base, ticket) = self.mutate_catalog(|cat, _eng| {
            for n in &names {
                cat.sequences.remove(n);
                cat.owners.remove(n);
                cat.sequence_grants.retain(|(s, _), _| s != n);
                cat.sequence_grant_grantors.retain(|(s, _, _), _| s != n);
            }
            Ok(())
        })?;
        crate::sql::exec::commit_role_catalog(self, cat, &base, ticket, "DROP SEQUENCE", cancel)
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
        let mut in_schema = false;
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
            in_schema = true;
        }
        let revoke = cur.eat_word("revoke");
        if !revoke && !cur.eat_word("grant") {
            return Err(parse_error(
                "expected GRANT or REVOKE in ALTER DEFAULT PRIVILEGES",
            ));
        }
        // ON SCHEMAS form: default privileges for schemas a role
        // creates later. The engine has a single pre-existing
        // schema and CREATE SCHEMA is not supported, so the form
        // is parsed, authorized and accepted with no stored
        // effect (PostgreSQL still refuses it with IN SCHEMA).
        let on_schemas = cur
            .toks
            .iter()
            .skip(cur.pos)
            .any(|t| matches!(t, Tok::Word(w) if w == "schemas"));
        if on_schemas {
            loop {
                let w = cur
                    .peek_word()
                    .map(str::to_string)
                    .ok_or_else(|| parse_error("expected schema privilege name"))?;
                if w == "all" {
                    cur.pos += 1;
                    cur.eat_word("privileges");
                } else if w == "create" || w == "usage" {
                    cur.pos += 1;
                } else {
                    return Err(parse_error(format!("unknown schema privilege {w:?}")));
                }
                if !cur.eat_sym(',') {
                    break;
                }
            }
            if !cur.eat_word("on") {
                return Err(parse_error("expected ON in ALTER DEFAULT PRIVILEGES"));
            }
            if !cur.eat_word("schemas") {
                return Err(parse_error("expected SCHEMAS after ON"));
            }
            if revoke {
                if !cur.eat_word("from") {
                    return Err(parse_error("expected FROM in ALTER DEFAULT PRIVILEGES"));
                }
            } else if !cur.eat_word("to") {
                return Err(parse_error("expected TO in ALTER DEFAULT PRIVILEGES"));
            }
            let grantees = self.parse_grantees(cur)?;
            if cur.eat_word("with") {
                let _ = cur.eat_word("grant");
                let _ = cur.eat_word("option");
            }
            if !cur.at_end() {
                return Err(parse_error(
                    "unexpected trailing tokens in ALTER DEFAULT PRIVILEGES",
                ));
            }
            if in_schema {
                return Err(Error::InvalidGrantOperation(
                    "cannot use IN SCHEMA clause when using GRANT/REVOKE ON SCHEMAS".to_string(),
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
            let (cat, base, ticket) = self.mutate_catalog(|_cat, _eng| Ok(()))?;
            return crate::sql::exec::commit_role_catalog(
                self,
                cat,
                &base,
                ticket,
                "ALTER DEFAULT PRIVILEGES",
                cancel,
            );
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
        let (cat, base, ticket) = self.mutate_catalog(|cat, _eng| {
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
        crate::sql::exec::commit_role_catalog(
            self,
            cat,
            &base,
            ticket,
            "ALTER DEFAULT PRIVILEGES",
            cancel,
        )
    }
}

// ---------------------------------------------------------------------------
// Plan-level enforcement
// ---------------------------------------------------------------------------

use crate::sql::expr::Expr;
use crate::sql::plan::{LogicalPlan, QueryPlan, SelectPlan, SourcePlan};

/// R5-1: the ONE exhaustive privilege walk over a planned query tree.
///
/// A single recursive traversal of `QueryPlan` / `SelectPlan` /
/// `SourcePlan` / `Expr` collecting, in one pass:
/// * every real table/view a statement touches (`tables` + qualifier
///   map, for table-level checks),
/// * every column referenced per underlying table (`cols`, for
///   column-level SELECT grants) — from every expression slot of
///   every select (projection, WHERE, GROUP BY, HAVING, ORDER BY,
///   DISTINCT ON, aggregate and window arguments/keys), from join
///   `ON`/`USING`/window-join expressions, and crucially from
///   subqueries embedded in expressions at any depth (scalar, IN,
///   EXISTS, ANY/ALL) by recursing into their plans with their own
///   scope — the path the pre-R5-1 collector never visited, which
///   let `SELECT a, (SELECT b FROM t LIMIT 1) FROM t` leak column
///   `b` to a `SELECT(a)`-only role,
/// * every expanded view (`views`) for owner-rights checks.
///
/// Every match in the walk is exhaustive with no wildcard arm:
/// adding an `Expr`, `QueryPlan`, `SourcePlan`, aggregate/window
/// registry, or select-slot field without handling it here is a
/// compile error, so a future plan node cannot silently become a
/// new hiding place for ungranted columns. `eng` is optional:
/// callers that only need tables/qualifiers/views (lock checks)
/// pass `None` and join-ON column attribution (which needs table
/// schemas) is skipped.
struct PrivCollector {
    tables: Vec<String>,
    quals: HashMap<String, String>,
    cols: HashMap<String, Vec<String>>,
    views: Vec<(String, QueryPlan)>,
    too_deep: bool,
}

impl PrivCollector {
    fn new() -> Self {
        Self {
            tables: Vec::new(),
            quals: HashMap::new(),
            cols: HashMap::new(),
            views: Vec::new(),
            too_deep: false,
        }
    }

    fn add_table(&mut self, name: &str) {
        if !self.tables.iter().any(|t| t == name) {
            self.tables.push(name.to_string());
        }
    }

    fn add_col(&mut self, table: &str, col: &str) {
        if table.is_empty() {
            return;
        }
        let v = self.cols.entry(table.to_string()).or_default();
        if !v.iter().any(|c| c == col) {
            v.push(col.to_string());
        }
    }
}

const PRIV_WALK_MAX_DEPTH: usize = 256;

/// Entry point: walk a whole query plan into a fresh collector.
fn priv_collect(eng: Option<&crate::Engine>, query: &QueryPlan) -> PrivCollector {
    let mut c = PrivCollector::new();
    priv_walk_query(eng, query, &mut c, 0);
    c
}

fn priv_walk_query(
    eng: Option<&crate::Engine>,
    query: &QueryPlan,
    c: &mut PrivCollector,
    depth: usize,
) {
    if depth > PRIV_WALK_MAX_DEPTH {
        c.too_deep = true;
        return;
    }
    match query {
        QueryPlan::Select(sel) => priv_walk_select(eng, sel, c, depth),
        QueryPlan::Union(u) => {
            priv_walk_query(eng, &u.left, c, depth + 1);
            priv_walk_query(eng, &u.right, c, depth + 1);
            for o in &u.order_by {
                priv_walk_expr(eng, &o.expr, c, depth + 1);
            }
        }
        QueryPlan::SetOp(s) => {
            priv_walk_query(eng, &s.left, c, depth + 1);
            priv_walk_query(eng, &s.right, c, depth + 1);
            for o in &s.order_by {
                priv_walk_expr(eng, &o.expr, c, depth + 1);
            }
        }
        QueryPlan::Values(v) => {
            // Non-literal cells can embed subqueries (main's flat
            // ValuesPlan); walk them like any other expression.
            for e in v.exprs.iter().flatten() {
                priv_walk_expr(eng, e, c, depth + 1);
            }
            for o in &v.order_by {
                priv_walk_expr(eng, &o.expr, c, depth + 1);
            }
        }
    }
}

/// Every expression slot of a select that can reference columns or
/// embed subqueries. Grouping sets and DISTINCT ON included; the
/// aggregate/window registries carry the arguments of the
/// `Expr::Aggregate`/`Expr::Window` references in projections.
fn priv_select_exprs(sel: &SelectPlan) -> Vec<&Expr> {
    let mut out: Vec<&Expr> = Vec::new();
    for p in &sel.projection {
        out.push(&p.expr);
    }
    if let Some(e) = &sel.where_expr {
        out.push(e);
    }
    for e in &sel.group_by {
        out.push(e);
    }
    for leg in &sel.grouping_sets {
        for e in leg {
            out.push(e);
        }
    }
    if let Some(e) = &sel.having {
        out.push(e);
    }
    for e in &sel.distinct_on {
        out.push(e);
    }
    for o in &sel.order_by {
        out.push(&o.expr);
    }
    for a in &sel.aggregates {
        if let Some(e) = &a.arg {
            out.push(e);
        }
        for e in &a.extra_args {
            out.push(e);
        }
        for o in &a.order_by {
            out.push(&o.expr);
        }
    }
    for w in &sel.windows {
        if let Some(e) = &w.arg {
            out.push(e);
        }
        if let Some(e) = &w.default {
            out.push(e);
        }
        for e in &w.partition_by {
            out.push(e);
        }
        for o in &w.order_by {
            out.push(&o.expr);
        }
    }
    out
}

/// Attribute referenced column indexes of `sel` (its own scope) to
/// underlying tables: fast path through `schema`, complex path
/// through the flattened `columns` + qualifier map.
fn priv_attribute_select(
    sel: &SelectPlan,
    idxs: &std::collections::BTreeSet<usize>,
    c: &mut PrivCollector,
) {
    if sel.source.is_none() {
        if let Some(t) = &sel.table {
            for &idx in idxs {
                if let Some(col) = sel.schema.get(idx) {
                    c.add_col(t, &col.name);
                }
            }
        }
        return;
    }
    for &idx in idxs {
        let Some(col) = sel.columns.get(idx) else {
            continue;
        };
        let table = match &col.underlying {
            Some(u) => Some(u.clone()),
            None => c.quals.get(&col.qualifier).cloned(),
        };
        if let Some(t) = table {
            // R6-1: attribute by the *physical* column name in the
            // underlying relation, never the FROM-alias output name
            // (a rename can disguise physical `b` as granted `a`).
            c.add_col(&t, &col.physical_name);
        }
    }
}

fn priv_walk_select(
    eng: Option<&crate::Engine>,
    sel: &SelectPlan,
    c: &mut PrivCollector,
    depth: usize,
) {
    // Source first: registers tables/qualifiers/views (and recurses
    // into derived/CTE bodies with their own scopes).
    if let Some(src) = &sel.source {
        priv_walk_source(eng, src, c, depth + 1);
    } else if let Some(t) = &sel.table {
        c.add_table(t);
        c.quals.insert(t.clone(), t.clone());
    }
    // Own-scope columns: planner's referenced set unioned with every
    // column index appearing in any expression slot (the union
    // guards plans rebuilt after planning, e.g. DISTINCT ON /
    // QUALIFY rewrites, whose referenced set lags their exprs).
    let mut idxs: std::collections::BTreeSet<usize> = sel.referenced_columns.clone();
    let exprs = priv_select_exprs(sel);
    for e in &exprs {
        e.collect_columns(&mut idxs);
    }
    if let Some(sample) = &sel.sample_by {
        idxs.insert(sample.ts_idx);
        idxs.extend(sample.key_cols.iter().copied());
    }
    if let Some(latest) = &sel.latest_on {
        idxs.insert(latest.ts_idx);
        idxs.extend(latest.key_cols.iter().copied());
    }
    priv_attribute_select(sel, &idxs, c);
    // Subqueries embedded in expressions: recurse with their own
    // scope (their columns attribute to their own tables).
    for e in exprs {
        priv_walk_expr(eng, e, c, depth + 1);
    }
}

/// Output columns of a FROM source as `(underlying table, physical
/// name, output name)` triples, for join-ON attribution. Derived/CTE
/// sides attribute to `None` (their inner walk covers the base
/// tables); view sides to the view name; table sides through the
/// engine schema. R6-1: attribution uses the *physical* name (the
/// relation's own column, before FROM-alias renames); the output
/// name is kept only for `USING` matching.
fn priv_source_output(
    eng: Option<&crate::Engine>,
    source: &SourcePlan,
) -> Vec<(Option<String>, String, String)> {
    fn renamed(
        mut cols: Vec<(Option<String>, String, String)>,
        aliases: &[String],
    ) -> Vec<(Option<String>, String, String)> {
        for (col, alias) in cols.iter_mut().zip(aliases.iter()) {
            col.2 = alias.clone();
        }
        cols
    }
    fn triple(table: Option<String>, physical: String) -> (Option<String>, String, String) {
        (table, physical.clone(), physical)
    }
    match source {
        SourcePlan::Table {
            name,
            column_aliases,
            ..
        } => {
            let Some(engine) = eng else {
                return Vec::new();
            };
            if engine.view_exists(name) {
                return Vec::new();
            }
            let cols = engine
                .lookup_table(name)
                .map(|h| {
                    h.schema()
                        .iter()
                        .map(|cd| triple(Some(name.clone()), cd.name.clone()))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            renamed(cols, column_aliases)
        }
        SourcePlan::Derived {
            query,
            column_aliases,
            view,
            ..
        } => {
            let view_cols: Vec<String> = match (eng, view) {
                (Some(engine), Some(v)) => engine.view_columns(v),
                _ => Vec::new(),
            };
            let cols: Vec<(Option<String>, String, String)> = query
                .output_names()
                .into_iter()
                .enumerate()
                .map(|(i, n)| {
                    let physical = view_cols.get(i).cloned().unwrap_or(n);
                    triple(view.clone(), physical)
                })
                .collect();
            renamed(cols, column_aliases)
        }
        SourcePlan::CteRef {
            query,
            column_aliases,
            cte_column_aliases,
            ..
        } => {
            let cols: Vec<(Option<String>, String, String)> = query
                .output_names()
                .into_iter()
                .enumerate()
                .map(|(i, n)| {
                    let physical = cte_column_aliases.get(i).cloned().unwrap_or(n);
                    triple(None, physical)
                })
                .collect();
            renamed(cols, column_aliases)
        }
        SourcePlan::Join { output, .. } => output
            .iter()
            .map(|col| {
                let table = col.underlying.clone().or_else(|| {
                    if !col.qualifier.is_empty() {
                        Some(col.qualifier.clone())
                    } else {
                        None
                    }
                });
                (table, col.physical_name.clone(), col.name.clone())
            })
            .collect(),
    }
}

fn priv_attribute_against(
    cols: &[(Option<String>, String, String)],
    idxs: &std::collections::BTreeSet<usize>,
    c: &mut PrivCollector,
) {
    for &idx in idxs {
        if let Some((Some(table), physical, _)) = cols.get(idx) {
            c.add_col(table, physical);
        }
    }
}

fn priv_walk_source(
    eng: Option<&crate::Engine>,
    source: &SourcePlan,
    c: &mut PrivCollector,
    depth: usize,
) {
    if depth > PRIV_WALK_MAX_DEPTH {
        c.too_deep = true;
        return;
    }
    match source {
        SourcePlan::Table { name, alias, .. } => {
            c.add_table(name);
            c.quals.insert(name.clone(), name.clone());
            if let Some(a) = alias {
                c.quals.insert(a.clone(), name.clone());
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
                // owner's rights (collected in `views`).
                c.add_table(v);
                c.views.push((v.clone(), (**query).clone()));
            } else {
                priv_walk_query(eng, query, c, depth + 1);
            }
            if !qualifier.is_empty() {
                // Derived columns have no single underlying table;
                // the inner query's own walk attributes its columns.
                c.quals.insert(qualifier.clone(), String::new());
            }
        }
        SourcePlan::CteRef {
            query, name, alias, ..
        } => {
            priv_walk_query(eng, query, c, depth + 1);
            c.quals.insert(name.clone(), String::new());
            if let Some(a) = alias {
                c.quals.insert(a.clone(), String::new());
            }
        }
        SourcePlan::Join {
            left,
            right,
            on,
            using,
            window,
            ..
        } => {
            // Join-condition columns are read by the statement and
            // need SELECT coverage on their underlying tables.
            let left_cols = priv_source_output(eng, left);
            let right_cols = priv_source_output(eng, right);
            let mut combined: Vec<(Option<String>, String, String)> = Vec::new();
            combined.extend(left_cols.iter().cloned());
            combined.extend(right_cols.iter().cloned());
            if let Some(on_expr) = on {
                let mut idxs = std::collections::BTreeSet::new();
                on_expr.collect_columns(&mut idxs);
                priv_attribute_against(&combined, &idxs, c);
                // Defense in depth (R6-1 regression): also attribute by
                // the column's *output* name as written in ON. Index
                // attribution alone can miss a FROM-alias rename when
                // the planner resolves the reference by output name but
                // reports the physical position (or vice versa); the
                // output name maps back to exactly one physical column
                // per side, and reading it needs that column's grant.
                let mut refs: Vec<(usize, String)> = Vec::new();
                collect_on_column_refs(on_expr, &mut refs);
                for (idx, name) in refs {
                    let side: &[(Option<String>, String, String)] = if idx < left_cols.len() {
                        &left_cols
                    } else {
                        &right_cols
                    };
                    for (table, physical, output) in side {
                        if output.eq_ignore_ascii_case(&name) {
                            if let Some(t) = table {
                                c.add_col(t, physical);
                            }
                            break;
                        }
                    }
                }
                priv_walk_expr(eng, on_expr, c, depth + 1);
            }
            for u in using {
                for (table, physical, output) in &combined {
                    // USING matches on the output name; the grant
                    // check needs the physical column (R6-1).
                    if output == u {
                        if let Some(t) = table {
                            c.add_col(t, physical);
                        }
                    }
                }
            }
            if let Some(w) = window {
                let mut lidx = std::collections::BTreeSet::new();
                w.left_time.collect_columns(&mut lidx);
                priv_attribute_against(&left_cols, &lidx, c);
                priv_walk_expr(eng, &w.left_time, c, depth + 1);
                let mut ridx = std::collections::BTreeSet::new();
                w.right_time.collect_columns(&mut ridx);
                let shifted: std::collections::BTreeSet<usize> = ridx
                    .iter()
                    .map(|i| i.saturating_sub(w.left_width))
                    .collect();
                priv_attribute_against(&right_cols, &shifted, c);
                priv_walk_expr(eng, &w.right_time, c, depth + 1);
            }
            priv_walk_source(eng, left, c, depth + 1);
            priv_walk_source(eng, right, c, depth + 1);
        }
    }
}

/// Exhaustive expression walk: recurse every child expression and
/// every embedded subquery plan. No wildcard arm — a new `Expr`
/// variant fails compilation until it is handled here.
fn priv_walk_expr(eng: Option<&crate::Engine>, expr: &Expr, c: &mut PrivCollector, depth: usize) {
    if depth > PRIV_WALK_MAX_DEPTH {
        c.too_deep = true;
        return;
    }
    match expr {
        Expr::Literal(_) => {}
        Expr::Default => {}
        Expr::Column { .. } => {}
        Expr::Unary { expr, .. } => priv_walk_expr(eng, expr, c, depth + 1),
        Expr::Binary { left, right, .. } => {
            priv_walk_expr(eng, left, c, depth + 1);
            priv_walk_expr(eng, right, c, depth + 1);
        }
        Expr::IsNull { expr, .. } => priv_walk_expr(eng, expr, c, depth + 1),
        Expr::InList { expr, list, .. } => {
            priv_walk_expr(eng, expr, c, depth + 1);
            for x in list {
                priv_walk_expr(eng, x, c, depth + 1);
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            priv_walk_expr(eng, expr, c, depth + 1);
            priv_walk_expr(eng, low, c, depth + 1);
            priv_walk_expr(eng, high, c, depth + 1);
        }
        Expr::Like { expr, pattern, .. } => {
            priv_walk_expr(eng, expr, c, depth + 1);
            priv_walk_expr(eng, pattern, c, depth + 1);
        }
        Expr::Case {
            operand,
            whens,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                priv_walk_expr(eng, op, c, depth + 1);
            }
            for (cond, res) in whens {
                priv_walk_expr(eng, cond, c, depth + 1);
                priv_walk_expr(eng, res, c, depth + 1);
            }
            if let Some(x) = else_result {
                priv_walk_expr(eng, x, c, depth + 1);
            }
        }
        Expr::Cast { expr, .. } => priv_walk_expr(eng, expr, c, depth + 1),
        Expr::Function { args, .. } => {
            for a in args {
                priv_walk_expr(eng, a, c, depth + 1);
            }
        }
        Expr::Extract { expr, .. } => priv_walk_expr(eng, expr, c, depth + 1),
        // Aggregate/Window arguments live in the owning SelectPlan's
        // registries and are walked by `priv_select_exprs`.
        Expr::Aggregate { .. } => {}
        Expr::IsDistinctFrom { left, right, .. } => {
            priv_walk_expr(eng, left, c, depth + 1);
            priv_walk_expr(eng, right, c, depth + 1);
        }
        Expr::ScalarSubquery { plan, .. } => priv_walk_query(eng, plan, c, depth + 1),
        Expr::InSubquery { expr, plan, .. } => {
            priv_walk_expr(eng, expr, c, depth + 1);
            priv_walk_query(eng, plan, c, depth + 1);
        }
        Expr::Window { .. } => {}
        Expr::AnyAllSubquery { expr, plan, .. } => {
            priv_walk_expr(eng, expr, c, depth + 1);
            priv_walk_query(eng, plan, c, depth + 1);
        }
        Expr::Exists { plan, .. } => priv_walk_query(eng, plan, c, depth + 1),
        Expr::StrictNull { args, body, .. } => {
            for a in args {
                priv_walk_expr(eng, a, c, depth + 1);
            }
            priv_walk_expr(eng, body, c, depth + 1);
        }
    }
}

fn collect_source_tables(
    source: &SourcePlan,
    tables: &mut Vec<String>,
    qualifiers: &mut HashMap<String, String>,
) {
    // R5-1: delegate to the one exhaustive walk (no engine: only
    // tables/qualifiers are needed by lock checks).
    let mut c = PrivCollector::new();
    priv_walk_source(None, source, &mut c, 0);
    for t in c.tables {
        if !tables.contains(&t) {
            tables.push(t);
        }
    }
    qualifiers.extend(c.quals);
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

/// Collect `(index, output name)` for every `Expr::Column` in an
/// expression (join-ON attribution by written name; see the JOIN arm
/// of `priv_walk_source`).
fn collect_on_column_refs(expr: &crate::sql::expr::Expr, out: &mut Vec<(usize, String)>) {
    use crate::sql::expr::Expr;
    let mut stack: Vec<&Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            Expr::Column { idx, name, .. } => out.push((*idx, name.clone())),
            Expr::Literal(_) | Expr::Default | Expr::Window { .. } | Expr::Aggregate { .. } => {}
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
            // Subquery plans have their own scopes; their columns are
            // attributed by the recursive `priv_walk_query`.
            Expr::ScalarSubquery { .. }
            | Expr::InSubquery { .. }
            | Expr::AnyAllSubquery { .. }
            | Expr::Exists { .. } => {}
        }
    }
}

// (R5-1: `referenced_columns_by_table` was replaced by the single
// exhaustive walk in `priv_collect` above, which also descends into
// expression subqueries — the old collector never did, which was
// the column-grant bypass.)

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

    pub(crate) fn check_query_select(
        &self,
        ident: &IdentitySnapshot,
        query: &QueryPlan,
    ) -> Result<()> {
        // R5-1: one exhaustive walk collects tables, per-table
        // referenced columns (including inside every expression
        // subquery), and expanded views.
        let collected = priv_collect(Some(self), query);
        if collected.too_deep {
            return Err(Error::Unsupported(
                "query nested too deeply for privilege analysis".to_string(),
            ));
        }
        let tables = &collected.tables;
        let cols_by_table = &collected.cols;
        for t in tables {
            if self.is_system_table(t) {
                // S5/N6: password-verifier catalogs are superuser-only;
                // other system views stay world-readable (masked where
                // needed, e.g. pg_roles returns masked verifiers).
                if t.eq_ignore_ascii_case("pg_authid") {
                    self.require_superuser(ident, "select from pg_authid")?;
                } else if t.eq_ignore_ascii_case("pg_shadow") {
                    self.require_superuser(ident, "select from pg_shadow")?;
                } else if t.eq_ignore_ascii_case("pg_stat_statements") {
                    // R6-3: cross-user statement statistics are
                    // superuser-only (PostgreSQL pg_read_all_stats).
                    self.require_superuser(ident, "select from pg_stat_statements")?;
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
            // Schema USAGE precedes the table privilege (PostgreSQL
            // reports the schema refusal first).
            self.require_schema_usage(ident)?;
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
        self.check_query_view_owners(&collected.views)?;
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
            login_user: owner.to_string(),
            session_user: owner.to_string(),
            current_user: owner.to_string(),
            effective,
            superuser,
            guc_superuser: superuser,
            catalog: cat,
            bootstrap_user: bootstrap,
            registered: true,
        }
    }

    fn check_query_view_owners(&self, views: &[(String, QueryPlan)]) -> Result<()> {
        for (view, inner) in views {
            let owner = self.object_owner(view);
            let owner_ident = self.identity_for_owner(&owner);
            self.check_query_select(&owner_ident, inner)?;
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
            QueryPlan::Values(v) => {
                for e in v.exprs.iter().flatten() {
                    self.check_expr_locks(ident, e)?;
                }
                for o in &v.order_by {
                    self.check_expr_locks(ident, &o.expr)?;
                }
                Ok(())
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
                } else if t.eq_ignore_ascii_case("pg_stat_statements") {
                    self.require_superuser(ident, "select from pg_stat_statements")?;
                }
                continue;
            }
            if !self.table_exists(&t) && !self.view_exists(&t) {
                continue;
            }
            self.require_schema_usage(ident)?;
            self.require_table_priv(ident, &t, PRIV_SELECT, None)?;
        }
        Ok(())
    }

    /// R5-1: every subquery embedded in these expressions must pass
    /// the full SELECT privilege check (tables + column grants) as
    /// the caller, wherever the expression sits (INSERT VALUES,
    /// UPDATE SET/WHERE, DELETE WHERE, RETURNING, ON CONFLICT, ...).
    fn check_expr_subquery_privs(
        &self,
        ident: &IdentitySnapshot,
        exprs: &[&crate::sql::expr::Expr],
    ) -> Result<()> {
        for e in exprs {
            let mut subs = Vec::new();
            collect_subqueries(e, &mut subs);
            for q in &subs {
                self.check_query_select(ident, q)?;
            }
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
        // R5-1: subqueries inside RETURNING expressions are checked
        // as SELECTs (previously collected and silently discarded).
        let returning_exprs: Vec<&crate::sql::expr::Expr> =
            returning.iter().map(|item| &item.expr).collect();
        self.check_expr_subquery_privs(ident, &returning_exprs)?;
        // Column indexes in RETURNING expressions refer to the target
        // schema; collect them best-effort.
        let mut cols: Vec<String> = Vec::new();
        if let Ok(handle) = self.lookup_table(table) {
            let schema = handle.schema();
            for item in returning {
                collect_column_refs(&item.expr, &mut cols, schema);
            }
        }
        // A RETURNING over a view target attributes columns to the
        // view itself (lookup_table misses views): fall back to the
        // collected names being empty -> table-level check inside
        // require_table_priv only when a grant names them; views
        // reached here were already column-checked by the caller
        // paths that plan through check_query_select.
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
        // R10 speed fix: with no roles configured enforcement is
        // inactive for every identity — return before building any
        // snapshot. Otherwise reuse the statement-entry snapshot
        // installed by begin_statement_identity instead of
        // rebuilding the same identity a second time.
        if !self.enforcement_possible() {
            return Ok(());
        }
        if let Some(ident) = identity_snapshot() {
            return self.check_plan_privileges_for(&ident, plan);
        }
        let ident = self.session_identity_for(None);
        self.check_plan_privileges_for(&ident, plan)
    }

    /// Plan-privilege check for an explicit wire session (COPY /
    /// subscription frontends plan + execute outside the engine's
    /// thread-local session, previously bypassing S1 checks).
    pub fn check_plan_privileges_for_session(&self, sid: u64, plan: &LogicalPlan) -> Result<()> {
        // R10 speed fix: empty catalog => enforcement inactive for
        // every identity; skip the snapshot build (explicit-session
        // callers cannot reuse the thread-local snapshot).
        if !self.enforcement_possible() {
            return Ok(());
        }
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
            LogicalPlan::Create { .. } => self.require_schema_create(&ident),
            // An index belongs to its table: only the table owner (or a
            // superuser) may create or drop one, and CREATE on the
            // schema is required as for every new object.
            LogicalPlan::CreateIndex { def, .. } => {
                // Creating an index reads the existing table, so it
                // needs USAGE on the schema as well as CREATE.
                self.require_object_schema_usage(&ident, &def.table)?;
                self.require_schema_create(&ident)?;
                self.require_owner(&ident, &def.table, &def.table)
            }
            LogicalPlan::DropIndex { names, .. } => {
                self.require_schema_usage(&ident)?;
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
            LogicalPlan::CreateTableAs { query, .. } => {
                self.require_schema_create(&ident)?;
                self.check_query_select(&ident, query)
            }
            LogicalPlan::Truncate { tables, .. } => {
                for t in tables {
                    self.require_object_schema_usage(&ident, t)?;
                    self.require_table_priv(&ident, t, PRIV_TRUNCATE, None)?;
                }
                Ok(())
            }
            LogicalPlan::CreateView {
                name,
                query_sql,
                columns: _,
                or_replace,
            } => {
                self.require_schema_create(&ident)?;
                if *or_replace && self.view_exists(name) {
                    self.require_owner(&ident, name, name)?;
                }
                self.check_sql_tables_select(&ident, query_sql)
            }
            LogicalPlan::DropView { names, .. } => {
                self.require_schema_usage(&ident)?;
                for n in names {
                    if self.view_exists(n) {
                        self.require_owner(&ident, n, n)?;
                    }
                }
                Ok(())
            }
            LogicalPlan::CreateMatView { query_sql, .. } => {
                self.require_schema_create(&ident)?;
                self.check_sql_tables_select(&ident, query_sql)
            }
            LogicalPlan::RefreshMatView { name, .. } => {
                self.require_schema_usage(&ident)?;
                self.require_owner(&ident, name, name)
            }
            LogicalPlan::DropMatView { names, .. } => {
                self.require_schema_usage(&ident)?;
                for n in names {
                    if self.matview_exists(n) {
                        self.require_owner(&ident, n, n)?;
                    }
                }
                Ok(())
            }
            LogicalPlan::RenameMatView { old, .. } => {
                self.require_schema_usage(&ident)?;
                self.require_owner(&ident, old, old)
            }
            LogicalPlan::CreateFunction { func, or_replace } => {
                self.require_schema_create(&ident)?;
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
                self.require_schema_usage(&ident)?;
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
                self.require_object_schema_usage(&ident, table)?;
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
                    self.require_schema_usage(&ident)?;
                    self.require_table_priv(&ident, source_table, PRIV_SELECT, None)?;
                }
                // R5-1: subqueries embedded in SET/WHERE read as the
                // caller and need full SELECT coverage.
                let mut check_exprs: Vec<&crate::sql::expr::Expr> =
                    assignments.iter().map(|(_, e)| e).collect();
                if let Some(e) = where_expr {
                    check_exprs.push(e);
                }
                self.check_expr_subquery_privs(&ident, &check_exprs)?;
                self.check_returning(&ident, table, returning)
            }
            LogicalPlan::DeleteUsing {
                table,
                source_table,
                where_expr,
                returning,
            } => {
                self.require_object_schema_usage(&ident, table)?;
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
                    self.require_schema_usage(&ident)?;
                    self.require_table_priv(&ident, source_table, PRIV_SELECT, None)?;
                }
                // R5-1: subqueries embedded in WHERE read as the caller.
                if let Some(e) = where_expr {
                    self.check_expr_subquery_privs(&ident, &[e])?;
                }
                self.check_returning(&ident, table, returning)
            }
            LogicalPlan::Seal { table, .. } | LogicalPlan::Compress { table, .. } => {
                self.require_object_schema_usage(&ident, table)?;
                self.require_owner(&ident, table, table)
            }
            LogicalPlan::Vacuum { tables, .. } => {
                if tables.is_empty() {
                    return self.require_superuser(&ident, "vacuum all tables");
                }
                for t in tables {
                    self.require_object_schema_usage(&ident, t)?;
                    self.require_owner(&ident, t, t)?;
                }
                Ok(())
            }
            LogicalPlan::Drop { names, .. } => {
                self.require_schema_usage(&ident)?;
                for n in names {
                    if self.table_exists(n) {
                        self.require_owner(&ident, n, n)?;
                    }
                }
                Ok(())
            }
            LogicalPlan::Insert(insert) => {
                self.require_object_schema_usage(&ident, &insert.table)?;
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
                // R5-1: subqueries embedded in VALUES expressions read
                // as the caller and need full SELECT coverage.
                if let crate::sql::plan::InsertSource::Values(rows) = &insert.source {
                    let exprs: Vec<&crate::sql::expr::Expr> = rows.iter().flatten().collect();
                    self.check_expr_subquery_privs(&ident, &exprs)?;
                }
                if let Some(oc) = &insert.on_conflict {
                    if let crate::sql::plan::OnConflictActionPlan::DoUpdate {
                        assignments,
                        where_expr,
                    } = &oc.action
                    {
                        self.require_table_priv(&ident, &insert.table, PRIV_UPDATE, None)?;
                        // R5-1: DO UPDATE reads target columns in the
                        // combined scope (target `0..n`, EXCLUDED
                        // `n..2n`); the target reads need SELECT
                        // coverage and embedded subqueries are checked
                        // as caller SELECTs.
                        let schema = self
                            .lookup_table(&insert.table)
                            .map(|h| h.schema().to_vec())
                            .unwrap_or_default();
                        let mut refs = std::collections::BTreeSet::new();
                        let mut check_exprs: Vec<&crate::sql::expr::Expr> = Vec::new();
                        for (_, e) in assignments {
                            e.collect_columns(&mut refs);
                            check_exprs.push(e);
                        }
                        if let Some(e) = where_expr {
                            e.collect_columns(&mut refs);
                            check_exprs.push(e);
                        }
                        let read: Vec<String> = refs
                            .into_iter()
                            .filter(|&i| i < schema.len())
                            .filter_map(|i| schema.get(i).map(|c| c.name.clone()))
                            .collect();
                        if !read.is_empty()
                            && !Self::snapshot_has_table_priv(
                                &ident,
                                &insert.table,
                                PRIV_SELECT,
                                Some(&read),
                            )
                        {
                            return Err(denied_table(&insert.table));
                        }
                        self.check_expr_subquery_privs(&ident, &check_exprs)?;
                    }
                }
                self.check_returning(&ident, &insert.table, &insert.returning)
            }
            LogicalPlan::Delete {
                table,
                where_expr,
                referenced_cols,
                returning,
            } => {
                self.require_object_schema_usage(&ident, table)?;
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
                // R5-1: subqueries embedded in WHERE read as the caller.
                if let Some(e) = where_expr {
                    self.check_expr_subquery_privs(&ident, &[e])?;
                }
                self.check_returning(&ident, table, returning)
            }
            LogicalPlan::Update {
                table,
                assignments,
                where_expr,
                referenced_cols,
                returning,
            } => {
                self.require_object_schema_usage(&ident, table)?;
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
                // R5-1: subqueries embedded in SET/WHERE read as the
                // caller and need full SELECT coverage.
                let mut check_exprs: Vec<&crate::sql::expr::Expr> =
                    assignments.iter().map(|(_, e)| e).collect();
                if let Some(e) = where_expr {
                    check_exprs.push(e);
                }
                self.check_expr_subquery_privs(&ident, &check_exprs)?;
                self.check_returning(&ident, table, returning)
            }
            LogicalPlan::Select(query) => self.check_query_select(&ident, query),
            LogicalPlan::Alter(alter) => {
                self.require_object_schema_usage(&ident, &alter.table)?;
                self.require_owner(&ident, &alter.table, &alter.table)
            }
            LogicalPlan::RenameTable { old, .. } => {
                self.require_schema_usage(&ident)?;
                self.require_owner(&ident, old, old)
            }
            LogicalPlan::Explain { inner, .. } => self.check_plan_privileges_for(&ident, inner),
            // BACKUP is node-local admin work: the pg layer restricts
            // it to the configured admin, and the engine re-checks
            // the *effective* identity so a gateway session whose
            // backend login is the admin but whose session
            // authorization is a restricted catalog role cannot
            // reach it either.
            LogicalPlan::Backup { .. } => self.require_superuser(&ident, "run BACKUP"),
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

#[cfg(test)]
mod tests_step430 {
    use crate::partition::{arm_sync_dir_fault_on_call, disarm_sync_dir_faults, entry_unproven};

    /// Issue #430 (table test for the last untested site):
    /// `write_roles_file` publishes `.roles` by tmp+rename, then
    /// syncs the data root (the file's entry) — that rename+sync
    /// is one proven unit, and it is the ONLY dir sync in a
    /// standalone CREATE ROLE persist. Arming the fault at step 0
    /// must fail the CREATE ROLE, roll the in-memory catalog
    /// back, and leave the published file registered unproven;
    /// an armed retry fails again; a disarmed retry succeeds and
    /// persists across restart. Arming steps 1 and 2 (beyond the
    /// persist's single sync) must not trip anything: the ack
    /// then happens only with step 0's sync successful.
    #[test]
    fn roles_persist_fails_at_every_step_and_retry_resyncs() {
        let mut cases = 0u32;
        for step in 0..3u64 {
            cases += 1;
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().to_path_buf();
            let roles_file = root.join(".roles");
            let e = crate::Engine::open(&root).expect("open engine");
            assert!(!roles_file.exists(), "step {step}: no .roles file yet");
            arm_sync_dir_fault_on_call(step);
            let res = e.execute("CREATE ROLE step430 LOGIN PASSWORD 'Str0ng!Passw0rd'");
            disarm_sync_dir_faults();
            if step == 0 {
                assert!(
                    res.is_err(),
                    "step 0 (the .roles root sync): CREATE ROLE must fail, got {res:?}"
                );
                assert!(
                    e.role_def("step430").is_none(),
                    "step 0: failed CREATE ROLE must roll back"
                );
                assert!(
                    roles_file.exists() && entry_unproven(&roles_file),
                    "step 0: published .roles file must be registered unproven"
                );
                // Armed retry must re-attempt the sync and fail again.
                arm_sync_dir_fault_on_call(0);
                let res2 = e.execute("CREATE ROLE step430 LOGIN PASSWORD 'Str0ng!Passw0rd'");
                disarm_sync_dir_faults();
                assert!(res2.is_err(), "step 0: armed retry must fail, got {res2:?}");
                assert!(
                    e.role_def("step430").is_none(),
                    "step 0: armed retry must still roll back"
                );
                e.execute("CREATE ROLE step430 LOGIN PASSWORD 'Str0ng!Passw0rd'")
                    .expect("clean retry");
            } else {
                res.expect("steps beyond the persist's single sync must not trip");
            }
            assert!(e.role_can_login("step430"), "step {step}: role after retry");
            assert!(roles_file.exists(), "step {step}: .roles file after retry");
            assert!(
                !entry_unproven(&roles_file),
                "step {step}: .roles still unproven after clean retry"
            );
            drop(e);
            let e2 = crate::Engine::open(&root).expect("reopen");
            assert!(
                e2.role_can_login("step430"),
                "step {step}: role must persist across restart"
            );
        }
        eprintln!("roles_persist step cases examined: N={cases}");
        assert_eq!(cases, 3);
    }
}
