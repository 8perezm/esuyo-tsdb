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

/// Grantee sentinel for `PUBLIC` grants (a role literally named
/// `__esuyo_public__` would collide; accepted and documented).
pub const PUBLIC_GRANTEE: &str = "__esuyo_public__";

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
                    cat.roles.insert(role.name.clone(), role);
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
                        (f[1].to_string(), f[2].to_string()),
                        (parse_privs(f[3]), f[4] == "1"),
                    );
                }
                "CGRANT" => {
                    if f.len() != 6 {
                        return None;
                    }
                    cat.column_grants.insert(
                        (f[1].to_string(), f[2].to_string(), f[3].to_string()),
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
                        .insert((f[1].to_string(), f[2].to_string()), parse_privs(f[3]));
                }
                _ => return None,
            }
        }
        Some(cat)
    }

    /// Effective role set for `current` (transitive membership closure
    /// honouring each member role's INHERIT flag), plus whether any
    /// member is a superuser. Unknown names yield just themselves.
    pub fn effective_set(&self, current: &str) -> (BTreeSet<String>, bool) {
        let mut set: BTreeSet<String> = BTreeSet::new();
        let mut stack = vec![current.to_string()];
        let mut superuser = false;
        while let Some(r) = stack.pop() {
            if !set.insert(r.clone()) {
                continue;
            }
            let Some(def) = self.roles.get(&r) else {
                continue;
            };
            if def.superuser {
                superuser = true;
            }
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
    pbkdf2::pbkdf2_hmac::<sha2::Sha256>(
        password.as_bytes(),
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
    let mut salted = vec![0u8; 32];
    pbkdf2::pbkdf2_hmac::<sha2::Sha256>(
        candidate,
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
    pub catalog: RoleCatalog,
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
        catalog: RoleCatalog::default(),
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

fn valid_role_name(name: &str) -> bool {
    !name.is_empty()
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
        self.roles.read().unwrap_or_else(|p| p.into_inner()).clone()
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
        *self.roles.write().unwrap_or_else(|p| p.into_inner()) = cat;
    }

    /// Persist `cat` to `<root>/.roles` (atomic temp-file + rename +
    /// fsync, like `.views/`). In-memory engines keep it in RAM only.
    pub(crate) fn persist_roles(&self, cat: &RoleCatalog) -> Result<()> {
        if let Some(path) = self.roles_dir_file() {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let mut tmp_os = path.as_os_str().to_owned();
            tmp_os.push(".tmp");
            let tmp = std::path::PathBuf::from(tmp_os);
            {
                use std::io::Write as _;
                let mut f = std::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&tmp)?;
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
            let old = std::mem::replace(&mut *guard, cat.clone());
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
                .entry((table.to_string(), grantee))
                .or_insert((0, false));
            entry.0 |= bits;
        }
    }

    /// Local deterministic cleanup when a DROP TABLE/VIEW/FUNCTION
    /// record applies (every node derives the same catalog).
    pub(crate) fn catalog_object_dropped(&self, key: &str) {
        let mut cat = self.roles_snapshot();
        if cat.roles.is_empty() && cat.owners.is_empty() {
            return;
        }
        let mut changed = cat.owners.remove(key).is_some();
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
        if changed {
            cat.version = cat.version.wrapping_add(1);
            let _ = self.install_role_catalog(cat);
        }
    }

    /// Local deterministic rename of owner/grant keys (RENAME TABLE
    /// apply on every node).
    pub(crate) fn catalog_object_renamed(&self, old: &str, new: &str) {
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
        let cat = self.roles_snapshot();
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
            if (priv_bit == PRIV_SELECT || priv_bit == PRIV_UPDATE)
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
    /// INSERT, TO needs SELECT.
    pub fn check_copy_privilege(&self, sid: u64, table: &str, from: bool) -> Result<()> {
        let ident = self.identity_for_session(sid);
        if !self.enforcement_active(&ident) {
            return Ok(());
        }
        let bit = if from { PRIV_INSERT } else { PRIV_SELECT };
        self.require_table_priv(&ident, table, bit, None)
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
    fn mutate_catalog<F>(&self, f: F) -> Result<RoleCatalog>
    where
        F: FnOnce(&mut RoleCatalog, &Self) -> Result<()>,
    {
        let engine = self;
        let mut cat = self.roles_snapshot();
        // Give mutations based on the virtual bootstrap row a real row
        // to edit only when the statement targets it explicitly — the
        // closure handles that via `ensure_real_role`.
        f(&mut cat, engine)?;
        cat.next_oid = cat
            .next_oid
            .max(cat.roles.values().map(|r| r.oid + 1).max().unwrap_or(11));
        cat.version = cat.version.wrapping_add(1);
        Ok(cat)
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
        let is_role_stmt = (first == "create" && (second == "role" || second == "user"))
            || (first == "alter" && (second == "role" || second == "user"))
            || (first == "drop" && (second == "role" || second == "user"))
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
            Some(Tok::Word(w)) if w == "create" => self.stmt_create_role(&mut cur, ident, cancel),
            Some(Tok::Word(w)) if w == "drop" => self.stmt_drop_role(&mut cur, ident, cancel),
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
        let cat = self.mutate_catalog(|cat, _eng| {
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
            let cat = self.mutate_catalog(|cat, eng| {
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
        let cat = self.mutate_catalog(|cat, eng| {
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
        let cat = self.mutate_catalog(|cat, eng| {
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
            if self.enforcement_active(ident) && !ident.superuser {
                return Err(permission_denied(
                    "must be superuser to set session authorization",
                ));
            }
            if self.role_def(&target).is_none() && target != ident.bootstrap_user {
                return Err(Error::UndefinedRole(target.clone()));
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
                if self.enforcement_active(ident)
                    && !ident.superuser
                    && !ident.catalog.is_member_of(&ident.session_user, &t)
                    && t != ident.session_user
                {
                    return Err(permission_denied(format!(
                        "permission denied to set role \"{t}\""
                    )));
                }
                if self.role_def(&t).is_none() && t != ident.bootstrap_user {
                    return Err(Error::UndefinedRole(t.clone()));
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

    fn parse_privilege_list(&self, cur: &mut Cursor) -> Result<(u8, Option<Vec<String>>)> {
        // Returns (bits, column list if SELECT (cols)/UPDATE (cols) form).
        let mut bits = 0u8;
        let mut columns: Option<Vec<String>> = None;
        loop {
            let w = match cur.peek_word().map(str::to_string) {
                Some(w) => w,
                None => return Err(parse_error("expected privilege name")),
            };
            if w == "all" {
                cur.pos += 1;
                cur.eat_word("privileges");
                bits |= PRIV_ALL;
            } else if let Some(bit) = priv_bit(&w) {
                cur.pos += 1;
                bits |= bit;
                if (bit == PRIV_SELECT || bit == PRIV_UPDATE) && cur.eat_sym('(') {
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
        Ok((bits, columns))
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
        bits: u8,
        columns: &Option<Vec<String>>,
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
        // Existing grant with GRANT OPTION covering the request.
        let _ = columns;
        ident.effective.iter().any(|g| {
            ident
                .catalog
                .table_grants
                .get(&(table.to_string(), g.clone()))
                .is_some_and(|(have, go)| *go && (have & bits) == bits)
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
        let is_priv_start = priv_bit(&first_word).is_some() || first_word == "all";
        if !is_priv_start {
            return self.stmt_grant_membership(cur, ident, cancel, revoke);
        }
        let (bits, columns) = self.parse_privilege_list(cur)?;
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
        if !revoke {
            if cur.eat_word("with") {
                if !cur.eat_word("grant") || !cur.eat_word("option") {
                    return Err(parse_error("expected GRANT OPTION after WITH"));
                }
                with_grant_option = true;
            }
        } else {
            cur.eat_word("cascade");
            cur.eat_word("restrict");
        }
        cur.eat_word("granted");
        if cur.peek_word() == Some("by") {
            cur.pos += 1;
            let _ = cur.ident();
        }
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
            if let Some(cols) = &columns {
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
            if !self.grantor_may_grant(ident, t, bits, &columns) {
                return Err(denied_table(t));
            }
        }
        for g in &grantees {
            if g != PUBLIC_GRANTEE && self.role_def(g).is_none() {
                return Err(Error::UndefinedRole(g.clone()));
            }
        }
        let cat = self.mutate_catalog(|cat, _eng| {
            for t in &tables {
                for g in &grantees {
                    if let Some(cols) = &columns {
                        for c in cols {
                            let entry = cat
                                .column_grants
                                .entry((t.clone(), c.clone(), g.clone()))
                                .or_insert((0, false));
                            if revoke {
                                if grant_option_for {
                                    entry.1 = false;
                                } else {
                                    entry.0 &= !bits;
                                }
                            } else {
                                entry.0 |= bits;
                                if with_grant_option {
                                    entry.1 = true;
                                }
                            }
                        }
                    } else {
                        let entry = cat
                            .table_grants
                            .entry((t.clone(), g.clone()))
                            .or_insert((0, false));
                        if revoke {
                            if grant_option_for {
                                entry.1 = false;
                            } else {
                                entry.0 &= !bits;
                            }
                        } else {
                            entry.0 |= bits;
                            if with_grant_option {
                                entry.1 = true;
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
    ) -> Result<QueryResult> {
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
        if cur.eat_word("with") {
            if !cur.eat_word("admin") || !cur.eat_word("option") {
                return Err(parse_error("expected ADMIN OPTION after WITH"));
            }
            with_admin = true;
        }
        cur.eat_word("granted");
        if cur.peek_word() == Some("by") {
            cur.pos += 1;
            let _ = cur.ident();
        }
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
        let cat = self.mutate_catalog(|cat, _eng| {
            for m in &members {
                for r in &roles {
                    if m == r {
                        return Err(parse_error(format!(
                            "role \"{m}\" cannot be a member of itself"
                        )));
                    }
                    // Cycle check: adding m -> r must not create a loop.
                    if cat.is_member_of(r, m) {
                        return Err(parse_error(format!(
                            "granting role \"{r}\" to \"{m}\" would create a membership cycle"
                        )));
                    }
                    if revoke {
                        if let Some(granted) = cat.memberships.get_mut(m) {
                            granted.remove(r);
                        }
                    } else {
                        cat.memberships
                            .entry(m.clone())
                            .or_default()
                            .insert(r.clone(), with_admin);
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
            }
            Ok(())
        })?;
        let tag = if revoke { "REVOKE ROLE" } else { "GRANT ROLE" };
        crate::sql::exec::commit_role_catalog(self, cat, tag, cancel)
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
        let (bits, _cols) = self.parse_privilege_list(cur)?;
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
        let cat = self.mutate_catalog(|cat, _eng| {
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
            query, qualifier, ..
        } => {
            collect_query_tables(query, tables, qualifiers);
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
                        SourcePlan::Derived { query, .. } => visit(query, out),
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
    /// Virtual catalog tables (incl. pg_authid) are sequence-free and
    /// readable by any login role; row-level masking in the catalog
    /// builders hides secrets from non-superusers.
    fn is_system_table(&self, name: &str) -> bool {
        name.starts_with("pg_")
            || SYSTEM_TABLES.contains(&name)
            || crate::sql::pg_compat::is_virtual_name(name)
    }

    fn check_query_select(&self, ident: &IdentitySnapshot, query: &QueryPlan) -> Result<()> {
        let mut tables: Vec<String> = Vec::new();
        let mut quals: HashMap<String, String> = HashMap::new();
        collect_query_tables(query, &mut tables, &mut quals);
        let cols_by_table = referenced_columns_by_table(query);
        for t in &tables {
            if self.is_system_table(t) {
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
        Ok(())
    }

    fn check_sql_tables_select(&self, ident: &IdentitySnapshot, sql: &str) -> Result<()> {
        for t in extract_from_tables(sql) {
            if self.is_system_table(&t) {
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
        if !self.enforcement_active(&ident) {
            return Ok(());
        }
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
                returning,
                ..
            } => {
                self.require_table_priv(&ident, table, PRIV_UPDATE, None)?;
                if !self.is_system_table(source_table) {
                    self.require_table_priv(&ident, source_table, PRIV_SELECT, None)?;
                }
                self.check_returning(&ident, table, returning)
            }
            LogicalPlan::DeleteUsing {
                table,
                source_table,
                returning,
                ..
            } => {
                self.require_table_priv(&ident, table, PRIV_DELETE, None)?;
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
                self.require_table_priv(&ident, &insert.table, PRIV_INSERT, None)?;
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
                table, returning, ..
            } => {
                self.require_table_priv(&ident, table, PRIV_DELETE, None)?;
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
            LogicalPlan::Explain { inner, .. } => self.check_plan_privileges(inner),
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
            Expr::InSubquery { expr, .. } => stack.push(expr),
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
