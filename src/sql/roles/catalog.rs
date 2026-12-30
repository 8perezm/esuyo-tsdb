use super::*;

fn migrate_grantee(s: &str) -> String {
    if s == LEGACY_PUBLIC_GRANTEE {
        PUBLIC_GRANTEE.to_string()
    } else {
        s.to_string()
    }
}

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

pub(super) fn priv_bit(name: &str) -> Option<u8> {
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
    pub(super) fn new(oid: u64, name: &str) -> Self {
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
    pub(super) engine: &'a crate::Engine,
    pub(super) ticket: u64,
    pub(super) active: bool,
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
        // #616: trailing integrity line over every preceding byte, so
        // a truncated/torn catalog file (even one cut at a line
        // boundary, which would otherwise parse as a smaller
        // catalog) is detected instead of silently losing the
        // roles/grants past the cut.
        let digest = crate::ops::sha256_hex(out.as_bytes());
        out.push_str(&format!("CHECKSUM\t{digest}\n"));
        out
    }

    /// Parse a serialized catalog. Returns `None` on any malformed
    /// line or checksum mismatch. A `CHECKSUM` trailer line (written
    /// by [`Self::serialize`]) is verified when present; legacy
    /// checksum-less texts (WAL fixtures) still parse here — the
    /// on-disk loaders use [`Self::parse_file`], which requires it.
    /// Callers must NOT fall back to an empty catalog on `None`
    /// (issue #616): the WAL apply path already errors, and
    /// `load_roles` refuses or recovers from a valid `.roles` slot.
    pub fn parse(text: &str) -> Option<RoleCatalog> {
        let body: &str = match text.rfind("\nCHECKSUM\t") {
            Some(pos) => {
                let trailer = text[pos + 1..].trim_end_matches('\n');
                if trailer.contains('\n') {
                    return None;
                }
                let expected = trailer.strip_prefix("CHECKSUM\t")?;
                let body = &text[..pos + 1];
                if crate::ops::sha256_hex(body.as_bytes()) != expected {
                    return None;
                }
                body
            }
            None => {
                if text.starts_with("CHECKSUM\t") {
                    return None;
                }
                text
            }
        };
        let mut cat = RoleCatalog {
            next_oid: 11,
            ..Default::default()
        };
        let mut lines = body.lines();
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

    /// Serialize the ON-DISK `.roles` file (issues #616/#649): ONE
    /// file carrying TWO identical slots of this catalog, each
    /// length- + SHA-256-framed, plus an `END` trailer SHA over the
    /// whole file. The file is published by a single temp-write +
    /// fsync + rename + dir-sync, so at every observable instant
    /// both slots belong to the same generation: a power cut can
    /// leave the previous generation or this one, never a mixture
    /// (the round-1 two-file design could leave `.roles.bak` one
    /// version behind `.roles` and resurrect a revoked grant).
    pub fn serialize_file(&self) -> String {
        let payload = self.serialize();
        let digest = crate::ops::sha256_hex(payload.as_bytes());
        let mut out = String::from("ESUYO-ROLES-FILE-V1\n");
        for _ in 0..2 {
            out.push_str(&format!("SLOT\t{}\t{digest}\n", payload.len()));
            out.push_str(&payload);
        }
        let whole = crate::ops::sha256_hex(out.as_bytes());
        out.push_str(&format!("END\t{whole}\n"));
        out
    }

    /// First offset of `needle` in `haystack` (raw bytes; the
    /// on-disk `.roles` parser never assumes UTF-8, issue #656).
    fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
        if needle.is_empty() || needle.len() > haystack.len() {
            return None;
        }
        haystack.windows(needle.len()).position(|w| w == needle)
    }

    /// Last offset of `needle` in `haystack` (raw bytes).
    fn rfind_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
        if needle.is_empty() || needle.len() > haystack.len() {
            return None;
        }
        haystack.windows(needle.len()).rposition(|w| w == needle)
    }

    /// The slot payloads of an on-disk file whose length + SHA-256
    /// frame verifies, in file order.
    ///
    /// Issue #656: framing is parsed on RAW BYTES, never on a
    /// whole-file `String`. A non-UTF-8 byte (or any other damage)
    /// in one slot's header or payload makes only that slot's
    /// frame unverifiable — it is rejected alone and scanning
    /// continues at the next line-start `SLOT` header, so the
    /// byte-exact duplicate slot still recovers the exact acked
    /// generation. A payload is accepted only when its frame
    /// SHA-256 over the exact payload bytes matches the header:
    /// accidental corruption cannot forge that, and an unmodified
    /// slot's bytes are exactly as written. (The frame SHA is
    /// unkeyed, as before: this guards corruption, and both slots
    /// of a published file always carry the same generation, so a
    /// recovered slot can never be a stale copy.)
    fn file_slots(bytes: &[u8]) -> Vec<&[u8]> {
        const MAGIC: &[u8] = b"ESUYO-ROLES-FILE-V1\n";
        const HDR: &[u8] = b"SLOT\t";
        let mut out = Vec::new();
        if !bytes.starts_with(MAGIC) {
            return out;
        }
        let mut search = MAGIC.len();
        while search < bytes.len() {
            let Some(rel) = Self::find_subslice(&bytes[search..], HDR) else {
                break;
            };
            let hdr_start = search + rel;
            // A slot header is line-start: right after the magic
            // line's `\n`, or after the previous payload's `\n`.
            if hdr_start != MAGIC.len() && bytes[hdr_start - 1] != b'\n' {
                search = hdr_start + 1;
                continue;
            }
            let after = &bytes[hdr_start + HDR.len()..];
            let Some(nl) = after.iter().position(|b| *b == b'\n') else {
                break;
            };
            let mut fields = after[..nl].split(|b| *b == b'\t');
            let len = fields
                .next()
                .and_then(|f| std::str::from_utf8(f).ok())
                .and_then(|s| s.parse::<usize>().ok());
            let sha = fields.next();
            let payload_start = hdr_start + HDR.len() + nl + 1;
            let payload = len
                .and_then(|n| payload_start.checked_add(n))
                .and_then(|end| bytes.get(payload_start..end));
            if let (Some(payload), Some(sha)) = (payload, sha) {
                if std::str::from_utf8(sha).is_ok_and(|s| s == crate::ops::sha256_hex(payload)) {
                    out.push(payload);
                }
            }
            // Advance by one byte past this header, not past the
            // claimed payload: a damaged length field must not be
            // able to skip over the following slot's header.
            search = hdr_start + 1;
        }
        out
    }

    /// Parse an ON-DISK catalog file (raw bytes, issue #656).
    /// Accepts the two-slot file from [`Self::serialize_file`]:
    /// returns the highest-version catalog among slots whose frame
    /// AND payload `CHECKSUM` verify (slot payloads of one
    /// published file are identical, so this is exact-generation
    /// recovery, never a stale copy). Only a payload whose frame
    /// SHA-256 verified is decoded as UTF-8 and parsed. A
    /// truncated/torn/edited/pre-checksum file with no valid slot
    /// returns `None` (issue #616: refuse, never start empty).
    pub(crate) fn parse_file(bytes: &[u8]) -> Option<RoleCatalog> {
        Self::file_slots(bytes)
            .into_iter()
            .filter(|p| Self::find_subslice(p, b"\nCHECKSUM\t").is_some())
            .filter_map(|p| std::str::from_utf8(p).ok())
            .filter_map(Self::parse)
            .max_by_key(|c| c.version)
    }

    /// Whether `bytes` is a completely intact on-disk file: valid
    /// `END` trailer over all preceding bytes and two valid slots.
    /// `load_roles` rewrites the file when this is false but a slot
    /// still recovered (damaged duplicate / missing trailer).
    pub(crate) fn file_is_whole(bytes: &[u8]) -> bool {
        let Some(pos) = Self::rfind_subslice(bytes, b"\nEND\t") else {
            return false;
        };
        let mut trailer = &bytes[pos + 1..];
        while trailer.last() == Some(&b'\n') {
            trailer = &trailer[..trailer.len() - 1];
        }
        if trailer.contains(&b'\n') {
            return false;
        }
        let Some(expected) = trailer.strip_prefix(b"END\t") else {
            return false;
        };
        if crate::ops::sha256_hex(&bytes[..pos + 1]).as_bytes() != expected {
            return false;
        }
        let slots = Self::file_slots(bytes);
        slots.len() == 2
            && slots.iter().all(|p| {
                Self::find_subslice(p, b"\nCHECKSUM\t").is_some()
                    && std::str::from_utf8(p).is_ok_and(|s| Self::parse(s).is_some())
            })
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
    pub(super) fn revoke_table_grant_cascade(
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
    pub(super) fn revoke_column_grant_cascade(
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
    pub(super) fn revoke_sequence_grant_cascade(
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
    pub(super) fn revoke_schema_grant_cascade(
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
    pub(super) fn revoke_membership_cascade(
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
