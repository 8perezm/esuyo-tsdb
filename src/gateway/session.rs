//! Per-client gateway sessions: startup packet + client auth
//! termination (SCRAM-SHA-256 server, MD5, cleartext, trust), then a
//! batch loop. A *batch* is a simple `Query`, or the extended-protocol
//! messages up to and including `Sync`. Each batch is classified,
//! routed (leader / eligible replica / pinned backend), replayed onto
//! the chosen backend (prepared statements + session SETs), and the
//! backend's messages are streamed back verbatim — except
//! `ParameterStatus`, of which only `esuyo_last_write_seq` is
//! forwarded (and remembered for read-your-writes verification).
//!
//! Failure semantics: a read-class unpinned batch whose backend dies
//! before anything was forwarded to the client is retried once on
//! another node; writes are never retried; a dead backend mid-batch
//! after forwarding yields SQLSTATE `08006`; no eligible leader for a
//! leader-bound batch yields `57P03`.

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::backend::{
    filter_options, BackendConn, BackendStartParams, CopyPump, PumpError, ReplayError,
    StatementProbe,
};
use super::classify::{
    classify_one, detect_virtual, extract_hint, session_authorization_target, split_statements,
    strip_leading_comments, Class, Consistency, Hint, SessionAuthorization, VirtualQuery,
};
use super::proto::{
    self, md5_password_response, parse_bind, parse_close, parse_describe, parse_execute,
    parse_parameter_status, parse_parse, parse_query, read_cstr, GwError, GwResult,
};
use super::{CancelRegistry, CancelTarget, ClusterState, GatewayConfig, NodeInfo, PidAllocator};

/// Mock password for an unknown gateway role (M-3): derived from the
/// *server* password with HMAC-SHA-256, so it is deterministic for
/// the server but unknowable to a client - no presented credential
/// can match it, and the exchange fails with the same 28P01 as a
/// wrong password for the real user.
fn mock_gateway_password(server_password: &str, user: &str) -> String {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;
    let key = if server_password.is_empty() {
        "esuyo-gateway-mock-server-secret"
    } else {
        server_password
    };
    let mut mac = HmacSha256::new_from_slice(key.as_bytes()).expect("hmac accepts any key length");
    mac.update(b"esuyo-gateway-mock-password:v1:");
    mac.update(user.as_bytes());
    let mut out = String::with_capacity(64);
    for b in mac.finalize().into_bytes() {
        out.push_str(&format!("{b:02x}"));
    }
    out
}
use crate::pg::AuthMode;
use crate::repl::state::Role;

/// Overall deadline for the pre-authentication phase (startup packet,
/// negotiation requests, and the password/SCRAM exchange). A peer that
/// has not finished authenticating within this budget is dropped, so
/// silent or trickling unauthenticated connections cannot hold gateway
/// connection permits indefinitely.
const AUTH_DEADLINE: Duration = Duration::from_secs(30);

/// Maximum frame size accepted during authentication. `GatewayConfig`'s
/// `max_frame_bytes` (64 MiB by default) is a *post*-auth limit for large
/// COPY/Bind payloads; password and SCRAM messages are a few hundred
/// bytes at most, so letting an unauthenticated peer announce a 64 MiB
/// frame there would let it force a large allocation before it proves
/// who it is. The startup packet is capped at 1 MiB in the negotiation
/// loop; this covers the messages that follow it.
const AUTH_FRAME_BYTES: usize = 64 * 1024;

// ---------------------------------------------------------------------
// Wire-level batch representation
// ---------------------------------------------------------------------

#[derive(Debug, Clone)]
struct FrontendMsg {
    tag: u8,
    payload: Vec<u8>,
    raw: Vec<u8>,
}

#[derive(Debug, Clone)]
struct RecordedStmt {
    /// Full Parse frame (tag + length + payload) for replay.
    frame: Vec<u8>,
    /// Original SQL text (also inside `frame`); kept directly so the
    /// metrics wrapper can classify Execute-only batches, which carry
    /// no SQL of their own.
    sql: String,
    class: Class,
    hint: Option<Hint>,
    virtual_kind: Option<VirtualQuery>,
    hash: u64,
}

#[derive(Debug, Clone)]
struct PortalInfo {
    statement: String,
    node: Option<usize>,
    suspended: bool,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum RouteDecision {
    /// Any node per consistency rules (reads, session SETs, BEGIN READ ONLY).
    ReadRoute,
    /// Must go to the leader.
    LeaderBound,
    #[default]
    Other,
}

/// LISTEN/UNLISTEN effect of a batch, for session pinning (see
/// [`Session::listen_pin`]). Only `UNLISTEN *` unpins: a partial
/// `UNLISTEN <channel>` may still leave channels registered on
/// the backend, so the pin is kept (conservative; pinning only
/// costs replica read-spread for this session).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListenCmd {
    Listen,
    UnlistenAll,
}

/// The last LISTEN / UNLISTEN * effect in one SQL statement, if any.
fn listen_cmd_of(sql: &str) -> Option<ListenCmd> {
    let s = strip_leading_comments(sql);
    let mut words = s.split_whitespace();
    match words.next()?.to_ascii_uppercase().as_str() {
        "LISTEN" => Some(ListenCmd::Listen),
        "UNLISTEN" => {
            let second = words.next().unwrap_or("").trim_end_matches(';');
            if second == "*" {
                Some(ListenCmd::UnlistenAll)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// The last LISTEN / UNLISTEN * effect across a batch's simple
/// Query texts and Parse queries, in order.
fn batch_listen_cmd(msgs: &[FrontendMsg]) -> Option<ListenCmd> {
    let mut found = None;
    for msg in msgs {
        match msg.tag {
            b'Q' => {
                if let Some(text) = parse_query(&msg.payload) {
                    for piece in split_statements(&text) {
                        if let Some(cmd) = listen_cmd_of(&piece) {
                            found = Some(cmd);
                        }
                    }
                }
            }
            b'P' => {
                if let Some((_, query)) = parse_parse(&msg.payload) {
                    if let Some(cmd) = listen_cmd_of(&query) {
                        found = Some(cmd);
                    }
                }
            }
            _ => {}
        }
    }
    found
}

/// Whether one SQL statement is a transaction-end command
/// (`COMMIT`/`END`/`ROLLBACK [TO SAVEPOINT]`): PostgreSQL (and the
/// backend's `on_parse`) still accepts those inside an aborted
/// transaction block, so a named Parse of one is registrable there
/// (#654 round 3).
fn is_tx_end_sql(sql: &str) -> bool {
    let s = strip_leading_comments(sql);
    let first = s
        .split_whitespace()
        .next()
        .unwrap_or("")
        .trim_end_matches(';');
    first.eq_ignore_ascii_case("COMMIT")
        || first.eq_ignore_ascii_case("END")
        || first.eq_ignore_ascii_case("ROLLBACK")
}

/// Whether one SQL statement is an UNLISTEN (of any channel or `*`).
fn is_unlisten_sql(sql: &str) -> bool {
    let s = strip_leading_comments(sql);
    let word_end = s
        .find(|c: char| !(c.is_ascii_alphabetic() || c == '_'))
        .unwrap_or(s.len());
    s[..word_end].eq_ignore_ascii_case("UNLISTEN")
}

/// Whether a batch contains any UNLISTEN statement (simple Query
/// pieces or extended Parse queries). Used to recover a session whose
/// LISTEN pin was lost: every statement errors with `08006` until the
/// client acknowledges the lost subscription with `UNLISTEN`.
fn batch_has_unlisten(msgs: &[FrontendMsg]) -> bool {
    for msg in msgs {
        match msg.tag {
            b'Q' => {
                if let Some(text) = parse_query(&msg.payload) {
                    if split_statements(&text).iter().any(|p| is_unlisten_sql(p)) {
                        return true;
                    }
                }
            }
            b'P' => {
                if let Some((_, query)) = parse_parse(&msg.payload) {
                    if is_unlisten_sql(&query) {
                        return true;
                    }
                }
            }
            _ => {}
        }
    }
    false
}

/// A LISTEN pin is only deliverable while its backend node is a
/// healthy leader/standalone node: notifications are node-local to
/// the backend session that registered the LISTEN, so a demoted or
/// dead node can no longer deliver the leader's notifications.
fn listen_role_healthy(healthy: bool, role: Option<Role>) -> bool {
    healthy && matches!(role, Some(Role::Leader) | Some(Role::Standalone))
}

fn listen_pin_is_stale(infos: &[NodeInfo], pin: usize) -> bool {
    match infos.iter().find(|i| i.idx == pin) {
        Some(info) => !listen_role_healthy(info.healthy, info.role),
        None => true,
    }
}

#[derive(Debug, Default, Clone)]
struct BatchPlan {
    decision: RouteDecision,
    /// LISTEN / UNLISTEN * effect of this batch, if any.
    listen_cmd: Option<ListenCmd>,
    hint: Option<Hint>,
    /// Execute/Describe of a portal bound by an earlier batch (in
    /// particular a suspended one) pins the batch to the node that
    /// holds the portal.
    portal_pin: Option<usize>,
    /// Portal executed by this batch (for suspension bookkeeping).
    execute_portal: Option<String>,
    /// All executed/referenced statements are gateway-virtual.
    virtual_batch: bool,
    /// Batch actually executes something (Execute or simple Query) —
    /// gates the per-node read/write counters.
    executes: bool,
    /// Batch contains a Parse (prepare-only batches).
    has_parse: bool,
    /// Batch executes a write-class statement while the session's
    /// role is read-only (refused at the gateway with 42501).
    write_violation: bool,
    /// Client-supplied `SET SESSION AUTHORIZATION` naming a user
    /// other than the gateway-authenticated user, or a
    /// DEFAULT/reset form that would restore the *backend* login
    /// user (refused at the gateway with 42501; the gateway owns
    /// client identity). Holds the offending target label.
    identity_violation: Option<String>,
    /// Named Parses in this batch that duplicate a statement already
    /// in the logical registry at their Parse point (#654): the
    /// backend scrub must NOT close them away, so the backend
    /// answers PostgreSQL's 42P05 and the original definition
    /// survives (the registry keeps the original entry).
    dup_named_parses: HashSet<String>,
    /// Subset of `dup_named_parses` whose original definition
    /// predates this batch (not parsed earlier in the same batch):
    /// that original must exist on the chosen backend before the
    /// batch is forwarded, or a backend that never saw the first
    /// Parse would wrongly accept the duplicate.
    preexisting_dup_parses: HashSet<String>,
    /// A duplicate named Parse involving a gateway-virtual
    /// statement (either definition): the batch must reach a
    /// backend (where the original was replayed physically) so
    /// the duplicate answers 42P05 instead of a virtual
    /// ParseComplete.
    dup_virtual_parse: bool,
    /// Every Parse occurrence in this batch, in order (#654 round
    /// 2): `Some((name, hash))` when the occurrence inserted the
    /// name into the logical registry at plan time, `None` for a
    /// duplicate occurrence (which inserts nothing). A per-attempt
    /// clone may upgrade a duplicate occurrence to `Some` when the
    /// original is proved dead (replay rejected, or backend
    /// Describe fails); upgraded occurrences that never reach a
    /// ParseComplete are rolled back out of the registry on error
    /// (see `attempt_on_node_inner`).
    parse_occurrences: Vec<Option<(String, u64)>>,
}

fn hash_str(s: &str) -> u64 {
    let mut h = DefaultHasher::new();
    s.hash(&mut h);
    h.finish()
}

/// Statement-invalidating effect of one SQL statement, if any:
/// `DEALLOCATE [PREPARE] <name>|ALL` and `DISCARD ALL` remove
/// prepared statements on the backend that executes them.
#[derive(Debug, Clone, PartialEq, Eq)]
enum StmtInvalidation {
    All,
    Name(String),
}

fn stmt_invalidation(sql: &str) -> Option<StmtInvalidation> {
    let s = strip_leading_comments(sql);
    let tokens: Vec<&str> = s.split_whitespace().collect();
    let first = tokens.first()?.to_ascii_uppercase();
    match first.as_str() {
        "DISCARD" => {
            let second = tokens.get(1).map(|t| t.trim_end_matches(';'));
            if second.is_some_and(|t| t.eq_ignore_ascii_case("ALL")) {
                Some(StmtInvalidation::All)
            } else {
                None
            }
        }
        "DEALLOCATE" => {
            let mut idx = 1;
            if tokens
                .get(idx)
                .is_some_and(|t| t.eq_ignore_ascii_case("PREPARE"))
            {
                idx += 1;
            }
            match tokens.get(idx) {
                None => Some(StmtInvalidation::All),
                Some(tok) => {
                    let name = tok.trim_end_matches(';').trim_matches('"');
                    if name.is_empty() || name.eq_ignore_ascii_case("ALL") {
                        Some(StmtInvalidation::All)
                    } else {
                        Some(StmtInvalidation::Name(name.to_string()))
                    }
                }
            }
        }
        _ => None,
    }
}

/// Statements a batch may have physically removed on the backend
/// that executes it: `Close`-statement names plus every
/// DEALLOCATE/DISCARD effect in its Parse/Query SQL. Applied
/// pessimistically (missing hash → replay) on kept connections.
fn batch_stmt_invalidations(msgs: &[FrontendMsg]) -> (HashSet<String>, bool) {
    fn apply(names: &mut HashSet<String>, all: &mut bool, eff: Option<StmtInvalidation>) {
        match eff {
            Some(StmtInvalidation::All) => *all = true,
            Some(StmtInvalidation::Name(n)) => {
                names.insert(n);
            }
            None => {}
        }
    }
    let mut names: HashSet<String> = HashSet::new();
    let mut all = false;
    for m in msgs {
        match m.tag {
            b'C' => {
                if let Some((b'S', name)) = parse_close(&m.payload) {
                    names.insert(name);
                }
            }
            b'P' => {
                if let Some((_, q)) = parse_parse(&m.payload) {
                    apply(&mut names, &mut all, stmt_invalidation(&q));
                }
            }
            b'Q' => {
                if let Some(q) = parse_query(&m.payload) {
                    for piece in split_statements(&q) {
                        apply(&mut names, &mut all, stmt_invalidation(&piece));
                    }
                }
            }
            _ => {}
        }
    }
    (names, all)
}

/// First SQL text carried by a batch (simple `Query` payload, else
/// the first extended-protocol `Parse`, else the recorded SQL of the
/// first `Bind`'s statement), for metrics classification only — the
/// text itself is never retained by the metrics layer.
fn batch_sql_text(
    msgs: &[FrontendMsg],
    statements: &HashMap<String, RecordedStmt>,
) -> Option<String> {
    for m in msgs {
        if m.tag == b'Q' {
            if let Some(q) = parse_query(&m.payload) {
                return Some(q);
            }
        }
    }
    for m in msgs {
        if m.tag == b'P' {
            if let Some((_, q)) = parse_parse(&m.payload) {
                return Some(q);
            }
        }
    }
    for m in msgs {
        if m.tag == b'B' {
            if let Some((_, stmt)) = parse_bind(&m.payload) {
                if let Some(rec) = statements.get(&stmt) {
                    return Some(rec.sql.clone());
                }
            }
        }
    }
    None
}

// ---------------------------------------------------------------------
// Session state
// ---------------------------------------------------------------------

struct Session {
    cluster: std::sync::Arc<ClusterState>,
    cfg: std::sync::Arc<GatewayConfig>,
    registry: CancelRegistry,
    backends: HashMap<usize, BackendConn>,
    /// Per-backend prepared-statement definitions (name -> query hash)
    /// as last known on that connection.
    backend_stmt_hashes: HashMap<usize, HashMap<String, u64>>,
    statements: HashMap<String, RecordedStmt>,
    portals: HashMap<String, PortalInfo>,
    tx_status: u8,
    tx_pin: Option<usize>,
    /// Node this session is pinned to because it issued LISTEN
    /// there (notifications are node-local to the backend session
    /// that registered the LISTEN, and the gateway only relays
    /// backend frames while executing a client batch, so a
    /// listener session must keep returning to that backend to
    /// receive its notifications at its next sync points).
    /// Cleared by `UNLISTEN *`, backend transport failure, or a
    /// not-leader refusal outside a transaction. The pin does
    /// not survive a leader failover onto a different node: the
    /// registration lived on the old leader's backend session.
    listen_pin: Option<usize>,
    /// The pinned LISTEN backend was lost (leader failover / demotion
    /// / transport failure). Every statement fails with `08006` until
    /// the client issues `UNLISTEN`, which acknowledges the lost
    /// subscription and clears the error state (review round 2).
    listen_lost: bool,
    consistency: Consistency,
    last_write_seq: u64,
    /// Raw SQL of session SETs to replay onto backend connections.
    /// Append-only (consecutive duplicates coalesced): replay order
    /// must end at the client's latest value for every parameter.
    session_sets: Vec<String>,
    /// Per-backend count of `session_sets` already applied on that
    /// backend connection (Phase 7e). Fresh connections replay all
    /// recorded sets in `get_backend`; already-connected backends
    /// are synced with the missing tail in `attempt_on_node` before
    /// the client batch is sent. Without this, a SHOW/SELECT routed
    /// to a pre-existing backend connection returned that backend's
    /// startup/default session state, not the client's SETs.
    backend_sets_applied: HashMap<usize, usize>,
    start_params: BackendStartParams,
    pid: i32,
    secret: i32,
    spread_counter: u64,
    /// Set by the relay loop when the backend sends an
    /// `ErrorResponse` during the current attempt; consumed (and
    /// reset) by `attempt_on_node`'s metrics wrapper.
    attempt_saw_error: bool,
    /// Node whose backend connection is in extended-protocol
    /// error-skip state (waiting for a `Sync`) because a
    /// Flush-terminated batch errored there and no `Sync` has been
    /// forwarded to it since. The next Sync-only client batch is
    /// pinned to this node; any other batch first resyncs it with
    /// a synthesized `Sync` (drained internally) so later batches
    /// routed there are not silently skipped by the backend.
    awaiting_sync: Option<usize>,
    /// A gateway-virtual Flush-terminated batch was answered
    /// without a `Sync`: the client's next Sync-only batch is
    /// answered by the gateway itself (its `ReadyForQuery` carries
    /// the gateway's tx status), not forwarded to a backend.
    pending_sync_virtual: bool,
    /// Authenticated catalog role for this client (`None` = the
    /// configured gateway user on the pre-roles path). Applied to
    /// every backend connection via SET SESSION AUTHORIZATION.
    auth_user: Option<String>,
    /// True when `auth_user` holds no write privilege anywhere:
    /// write-classified batches are refused locally (42501) before
    /// routing; the backend enforces per-table regardless.
    read_only_role: bool,
}

/// Parse a whole-statement literal
/// `SELECT set_config('name', 'value', false)` (#176 gateway replay).
/// Returns the lower-cased name and the literal value; `None` for any
/// other shape (non-literal arguments, `is_local = true`, extra
/// expressions, invalid parameter name).
fn parse_literal_set_config(sql: &str) -> Option<(String, String)> {
    fn skip_ws(s: &str) -> &str {
        s.trim_start()
    }
    fn take_word<'a>(s: &'a str, word: &str) -> Option<&'a str> {
        let s = skip_ws(s);
        // `get(..n)`, never `split_at(n)`/`s[..n]`: byte `n` may fall
        // inside a multi-byte UTF-8 character of client-supplied SQL
        // (#181), which panics; a non-boundary cut is just no match.
        let head = s.get(..word.len())?;
        if head.eq_ignore_ascii_case(word) {
            // `head` matched an all-ASCII word, so `word.len()` is a
            // char boundary here.
            Some(&s[word.len()..])
        } else {
            None
        }
    }
    fn take_str(s: &str) -> Option<(String, &str)> {
        let s = skip_ws(s);
        let mut rest = s.strip_prefix('\'')?;
        let mut out = String::new();
        loop {
            let i = rest.find('\'')?;
            out.push_str(&rest[..i]);
            let after = &rest[i + 1..];
            if let Some(tail) = after.strip_prefix('\'') {
                out.push('\'');
                rest = tail;
            } else {
                return Some((out, after));
            }
        }
    }
    fn take_comma(s: &str) -> Option<&str> {
        skip_ws(s).strip_prefix(',')
    }
    let s = take_word(sql, "select")?;
    // `pg_catalog.set_config` / bare `set_config`, nothing between.
    let s = skip_ws(s);
    let s = match s.get(.."pg_catalog.".len()) {
        Some(head) if head.eq_ignore_ascii_case("pg_catalog.") => &s["pg_catalog.".len()..],
        _ => s,
    };
    let s = take_word(s, "set_config")?;
    let s = skip_ws(s).strip_prefix('(')?;
    let (name, s) = take_str(s)?;
    let s = take_comma(s)?;
    let (value, s) = take_str(s)?;
    let s = take_comma(s)?;
    let s = skip_ws(s);
    // is_local must be the literal `false` (session-level only).
    // Char-safe (`get`, never `s[..5]`): the third argument is
    // client-supplied text and byte 5 may sit inside a multi-byte
    // character (`aaéé` panicked the gateway worker, #181).
    let s = take_word(s, "false")?;
    let s = skip_ws(s)
        .strip_prefix(')')?
        .trim()
        .trim_end_matches(';')
        .trim();
    if !s.is_empty() {
        return None;
    }
    let name = name.trim().to_ascii_lowercase();
    if name.is_empty()
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
    {
        return None;
    }
    Some((name, value))
}

impl Session {
    fn log(&self, msg: &str) {
        if self.cfg.log_routing {
            crate::log_line!("[gateway] {msg}");
        }
    }

    fn pick(&mut self, candidates: &[usize]) -> Option<usize> {
        if candidates.is_empty() {
            return None;
        }
        self.spread_counter = self.spread_counter.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        let mix = nanos ^ self.spread_counter.rotate_left(23);
        candidates.get((mix as usize) % candidates.len()).copied()
    }

    /// Node spec for routing results of a fresh snapshot.
    fn leader(&self, infos: &[NodeInfo]) -> Option<usize> {
        ClusterState::leader_from(infos)
    }

    async fn get_backend(&mut self, node: usize) -> GwResult<BackendConn> {
        if let Some(conn) = self.backends.remove(&node) {
            return Ok(conn);
        }
        let spec = self
            .cluster
            .node_spec(node)
            .ok_or_else(|| GwError::Protocol(format!("unknown node {node}")))?;
        let sets = self.session_sets.clone();
        let mut conn =
            BackendConn::connect(node, spec.pg_addr, &self.cfg, &self.start_params).await?;
        // Applying the client's authenticated catalog role: the
        // backend connection logged in as the (superuser) backend
        // user, so SET SESSION AUTHORIZATION is permitted there and
        // the backend then enforces this role's privileges on every
        // statement of this connection. The FLOOR form also rebases
        // the backend session's login (floor) user to the client
        // identity, so a later client `... DEFAULT` /
        // `RESET SESSION AUTHORIZATION` on this connection can
        // only restore the client identity, never the backend
        // user. Fail closed on refusal.
        if let Some(user) = &self.auth_user {
            if user != &self.cfg.backend_user {
                let sql = format!("SET SESSION AUTHORIZATION FLOOR {}", quote_ident(user));
                match conn
                    .internal_simple_query(&sql, Duration::from_secs(5))
                    .await
                {
                    Ok(_) => {}
                    Err(GwError::Closed) | Err(GwError::Io(_)) => {
                        return Err(GwError::Closed);
                    }
                    Err(e) => {
                        return Err(GwError::Protocol(format!(
                            "backend refused session authorization for role {user:?}: {e}"
                        )));
                    }
                }
            }
        }
        // Replay session SETs recorded from the client.
        for sql in &sets {
            match conn
                .internal_simple_query(sql, Duration::from_secs(5))
                .await
            {
                Ok(_) => {}
                Err(GwError::Closed) | Err(GwError::Io(_)) => {
                    return Err(GwError::Closed);
                }
                Err(_) => { /* SQL-level refusal: ignore, best effort */ }
            }
        }
        // A fresh physical connection has an empty statement store:
        // reset (never inherit) any hashes recorded for a previous
        // connection to this node.
        self.backend_stmt_hashes.insert(node, HashMap::new());
        self.backend_sets_applied.insert(node, sets.len());
        Ok(conn)
    }

    /// Apply any recorded session SETs this backend connection has
    /// not seen yet (in record order), before a client batch runs on
    /// it. `Err(())` = transport failure (caller treats the attempt
    /// as transport-failed before anything was forwarded).
    async fn sync_session_sets(&mut self, node: usize, conn: &mut BackendConn) -> Result<(), ()> {
        let applied = self.backend_sets_applied.get(&node).copied().unwrap_or(0);
        if applied >= self.session_sets.len() {
            return Ok(());
        }
        let tail: Vec<String> = self.session_sets[applied..].to_vec();
        for sql in &tail {
            match conn
                .internal_simple_query(sql, Duration::from_secs(5))
                .await
            {
                Ok(_) => {}
                Err(GwError::Closed) | Err(GwError::Io(_)) => return Err(()),
                Err(_) => { /* SQL-level refusal: ignore, best effort (as connect replay) */ }
            }
        }
        let total = self.session_sets.len();
        self.backend_sets_applied.insert(node, total);
        Ok(())
    }

    fn put_backend(&mut self, node: usize, conn: BackendConn) {
        self.backends.insert(node, conn);
    }

    async fn discard_backend(&mut self, node: usize, conn: BackendConn) {
        // The physical connection (and with it every prepared
        // statement it held) is gone: forget both the session SETs
        // and the statement hashes recorded for it, here at the
        // single discard site, so no caller can resurrect stale
        // hashes onto the next connection to this node.
        self.backend_sets_applied.remove(&node);
        self.backend_stmt_hashes.remove(&node);
        let mut c = conn;
        c.close().await;
    }

    /// Verify `seq` is visible on `node` (snapshot fast-path, else the
    /// backend's `esuyo_wait_for_seq`). Returns true when verified.
    async fn verify_seq(&mut self, node: usize, seq: u64, infos: &[NodeInfo]) -> bool {
        if info_applied(infos, node) >= seq && seq > 0 {
            return true;
        }
        let budget_ms = self.cfg.wait_for_seq_timeout_ms;
        match self.get_backend(node).await {
            Ok(mut conn) => {
                let res = conn.wait_for_seq(seq, budget_ms).await;
                match res {
                    Ok(true) => {
                        self.put_backend(node, conn);
                        true
                    }
                    Ok(false) => {
                        self.put_backend(node, conn);
                        false
                    }
                    Err(_) => {
                        self.cluster.mark_unhealthy(node).await;
                        self.discard_backend(node, conn).await;
                        self.backend_stmt_hashes.remove(&node);
                        false
                    }
                }
            }
            Err(_) => false,
        }
    }

    /// Drain a backend connection that a Flush-terminated batch
    /// left in extended-protocol error-skip state: send it a
    /// `Sync` and consume the answering `ReadyForQuery` here, so
    /// the connection is clean for whichever batch lands on it
    /// next. The `ReadyForQuery` is not forwarded (the client
    /// never sees a second one for the batch it already got its
    /// error from); its tx-status byte is still tracked.
    async fn resync_node(&mut self, node: usize) {
        let Ok(mut conn) = self.get_backend(node).await else {
            self.awaiting_sync = None;
            return;
        };
        let sync = proto::frame_bytes(b'S', &[]);
        let mut ok = conn.write_raw(&sync).await.is_ok();
        if ok {
            loop {
                match tokio::time::timeout(Duration::from_secs(5), conn.read_message()).await {
                    Ok(Ok(Some((b'Z', payload)))) => {
                        if !payload.is_empty() {
                            self.tx_status = payload[0];
                        }
                        break;
                    }
                    Ok(Ok(Some(_))) => continue,
                    _ => {
                        ok = false;
                        break;
                    }
                }
            }
        }
        if ok {
            self.put_backend(node, conn);
        } else {
            self.cluster.mark_unhealthy(node).await;
            self.discard_backend(node, conn).await;
        }
        self.awaiting_sync = None;
    }
}

fn info_applied(infos: &[NodeInfo], idx: usize) -> u64 {
    infos
        .iter()
        .find(|i| i.idx == idx)
        .map(|i| i.applied_seq)
        .unwrap_or(0)
}

/// Extract `-c esuyo.consistency=<v>` from a startup `options` string.
fn extract_consistency_option(options: &str) -> Option<String> {
    let tokens: Vec<&str> = options.split_whitespace().collect();
    let mut i = 0;
    while i < tokens.len() {
        if tokens[i] == "-c" {
            if let Some(assign) = tokens.get(i + 1) {
                if let Some((name, value)) = assign.split_once('=') {
                    if name.eq_ignore_ascii_case("esuyo.consistency") {
                        return Some(value.trim_matches('\'').to_string());
                    }
                    i += 2;
                    continue;
                }
                if assign.eq_ignore_ascii_case("esuyo.consistency") {
                    if let Some(v) = tokens.get(i + 2) {
                        return Some(v.trim_matches('\'').to_string());
                    }
                }
                i += 3;
                continue;
            }
        }
        i += 1;
    }
    None
}

/// The connect-time refusal for a client startup packet, or
/// `None` when it may be greeted. This is the ONE validator the
/// direct server's startup handler applies
/// (`crate::pg::parse_startup_options` + `startup_pair_refusal`,
/// #512), run here because the gateway terminates client startup
/// itself.
///
/// Direct parameters are judged first (the packet map carries no
/// order), then the `options` string structurally and pair by
/// pair, in the PG 18.7 shapes (55P02 read-only GUC, 42601
/// malformed options, 42704 unknown name, 22023 bad value).
fn startup_refusal(direct_params: &[(String, String)], options: &str) -> Option<(String, String)> {
    for (name, value) in direct_params {
        if name.eq_ignore_ascii_case("options") {
            continue;
        }
        if let Some(r) = crate::pg::startup_pair_refusal(name, value, true) {
            return Some(r);
        }
    }
    match crate::pg::parse_startup_options(options) {
        Err(r) => Some(r),
        Ok(pairs) => pairs
            .iter()
            .find_map(|(n, v)| crate::pg::startup_pair_refusal(n, v, false)),
    }
}

// ---------------------------------------------------------------------
// Connection entry: startup negotiation + auth termination
// ---------------------------------------------------------------------

struct StartupParams {
    user: String,
    database: Option<String>,
    application_name: Option<String>,
    client_encoding: Option<String>,
    options: String,
    /// Direct timeout/limit startup parameters (round 2, F1;
    /// lower-cased name + raw value), captured before unknown keys
    /// are dropped so bad values can be refused at the greeting
    /// instead of being silently dropped.
    timeout_params: Vec<(String, String)>,
    /// Every direct startup parameter as presented (name + raw
    /// value), for the shared #512 connect-time validation at the
    /// greeting (`startup_refusal`).
    direct_params: Vec<(String, String)>,
}

/// Auth material for one catalog role, fetched from the leader over
/// the internal superuser-only `esuyo_role_verifier` channel.
#[derive(Debug, Clone)]
struct RoleAuthInfo {
    login: bool,
    superuser: bool,
    verifier: String,
    md5_hex: String,
    has_write: bool,
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// First cell of a DataRow payload as text (None = NULL/short).
fn parse_first_cell(payload: &[u8]) -> Option<String> {
    if payload.len() < 6 {
        return None;
    }
    let len = i32::from_be_bytes(payload[2..6].try_into().ok()?);
    if len < 0 {
        return None;
    }
    let len = len as usize;
    let cell = payload.get(6..6 + len)?;
    String::from_utf8(cell.to_vec()).ok()
}

/// Fetch `user`'s auth info from the current leader via a short-lived
/// backend-user connection: `SELECT esuyo_role_verifier('<user>')`.
/// `None` = unknown role, no leader, or any transport/SQL failure
/// (callers fail closed with dummy material / does-not-exist).
async fn fetch_role_auth_info(
    cluster: &ClusterState,
    cfg: &GatewayConfig,
    user: &str,
) -> Option<RoleAuthInfo> {
    let infos = cluster.snapshot().await;
    let leader = ClusterState::leader_from(&infos)?;
    let spec = cluster.node_spec(leader)?;
    let start = BackendStartParams {
        application_name: Some("esuyo-gateway-role-auth".to_string()),
        client_encoding: Some("UTF8".to_string()),
        ..Default::default()
    };
    let mut conn = BackendConn::connect(leader, spec.pg_addr, cfg, &start)
        .await
        .ok()?;
    let sql = format!("SELECT esuyo_role_verifier('{}')", user.replace('\'', "''"));
    let result = conn
        .internal_simple_query(&sql, Duration::from_secs(5))
        .await;
    conn.close().await;
    let messages = result.ok()?;
    for (tag, payload) in &messages {
        if *tag == b'E' {
            return None;
        }
        if *tag == b'D' {
            let text = parse_first_cell(payload)?;
            let parts: Vec<&str> = text.split('|').collect();
            if parts.len() != 6 {
                return None;
            }
            return Some(RoleAuthInfo {
                login: parts[0] == "1",
                superuser: parts[1] == "1",
                verifier: parts[2].to_string(),
                md5_hex: parts[3].to_string(),
                has_write: parts[5] == "1",
            });
        }
    }
    None
}

pub type PermitSlot = std::sync::Arc<std::sync::Mutex<Option<tokio::sync::OwnedSemaphorePermit>>>;

pub async fn handle_connection(
    mut stream: TcpStream,
    peer: SocketAddr,
    cluster: std::sync::Arc<ClusterState>,
    cfg: std::sync::Arc<GatewayConfig>,
    registry: CancelRegistry,
    pid_alloc: std::sync::Arc<PidAllocator>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
) -> GwResult<()> {
    // Round 6: the max_connections permit is released before a
    // verified failure is parked (parked failures have their own
    // budget in AuthThrottle and must never exhaust the pool).
    let permit_slot: PermitSlot = std::sync::Arc::new(std::sync::Mutex::new(permit));
    // One fixed deadline covers negotiation and every auth read below,
    // so repeated SSL/GSS requests or trickled bytes cannot extend it.
    let auth_deadline = tokio::time::Instant::now() + AUTH_DEADLINE;
    // ---- negotiation loop (TLS/GSS are refused with 'N') ----
    let params = loop {
        let mut len_buf = [0u8; 4];
        match tokio::time::timeout_at(auth_deadline, stream.read_exact(&mut len_buf)).await {
            Ok(Ok(_)) => {}
            Ok(Err(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
            Ok(Err(e)) => return Err(GwError::Io(e)),
            Err(_) => return Ok(()),
        }
        let len = i32::from_be_bytes(len_buf);
        if len < 4 || len as usize > 1_048_576 {
            return Err(GwError::Protocol(format!(
                "absurd startup packet length {len}"
            )));
        }
        let mut body = vec![0u8; (len - 4) as usize];
        match tokio::time::timeout_at(auth_deadline, stream.read_exact(&mut body)).await {
            Ok(result) => {
                result.map_err(GwError::Io)?;
            }
            Err(_) => return Ok(()),
        }
        if body.len() < 4 {
            return Err(GwError::Protocol("short startup packet".into()));
        }
        let code = i32::from_be_bytes(body[0..4].try_into().unwrap_or([0; 4]));
        match code {
            80877103 | 80877104 => {
                // SSLRequest / GSSENCRequest: we do not offer TLS.
                stream.write_all(b"N").await.map_err(GwError::Io)?;
                stream.flush().await.map_err(GwError::Io)?;
                continue;
            }
            80877102 => {
                // CancelRequest: [len][code][pid][secret]
                if body.len() >= 12 {
                    let cpid = i32::from_be_bytes(body[4..8].try_into().unwrap_or([0; 4]));
                    let csecret = i32::from_be_bytes(body[8..12].try_into().unwrap_or([0; 4]));
                    super::try_cancel(&mut stream, cpid, csecret, &registry).await;
                }
                return Ok(());
            }
            196608 => {
                let mut pos = 4usize;
                let mut map: HashMap<String, String> = HashMap::new();
                while pos < body.len() {
                    let Some(k) = read_cstr(&body, &mut pos) else {
                        break;
                    };
                    if k.is_empty() {
                        break;
                    }
                    let v = read_cstr(&body, &mut pos).unwrap_or_default();
                    map.insert(k, v);
                }
                let timeout_params: Vec<(String, String)> = map
                    .iter()
                    .filter_map(|(k, v)| {
                        let lk = k.to_ascii_lowercase();
                        (crate::sql::session_guc::is_timeout_guc(&lk)
                            || matches!(
                                lk.as_str(),
                                "esuyo_query_memory_limit"
                                    | "esuyo_result_memory_limit"
                                    | "esuyo_timestamp_precision"
                            ))
                        .then(|| (lk, v.clone()))
                    })
                    .collect();
                let direct_params: Vec<(String, String)> =
                    map.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                break StartupParams {
                    direct_params,
                    user: map.remove("user").unwrap_or_default(),
                    database: map.remove("database"),
                    application_name: map.remove("application_name"),
                    client_encoding: map.remove("client_encoding"),
                    options: map.remove("options").unwrap_or_default(),
                    timeout_params,
                };
            }
            other => {
                let _ = proto::write_raw(
                    &mut stream,
                    &proto::msg_error_response(
                        "08P01",
                        "FATAL",
                        &format!("unsupported frontend protocol version {other:#x}"),
                    ),
                )
                .await;
                return Ok(());
            }
        }
    };

    // #165 + #512: refuse malformed startup packets FATAL at the
    // greeting, exactly as PostgreSQL and the direct server do
    // (55P02 read-only GUC, 42601 malformed `options`, 42704
    // unknown parameter, 22023 bad timeout/limit value) — never
    // greet and forward them to a backend to be seeded and
    // ignored there. (Good `options` values ride along via
    // `filter_options` and seed normally; good direct timeout
    // parameters ride along as `-c` pairs, other direct
    // parameters are dropped by the gateway by design, as
    // before.)
    if let Some((code, message)) = startup_refusal(&params.direct_params, &params.options) {
        let _ = proto::write_raw(
            &mut stream,
            &proto::msg_error_response(&code, "FATAL", &message),
        )
        .await;
        return Ok(());
    }

    // Only the configured user terminates at the gateway on the
    // pre-roles path (main behaviour); any other user takes the
    // catalog-role path below, and unknown/NOLOGIN roles run the
    // same mock-credential exchange as a wrong password (M-3).
    let known_user = params.user == cfg.user;
    // Multi-user catalog roles: when the startup user is not the
    // configured gateway user, fetch the role's auth material from
    // the leader (internal superuser-only query over a short-lived
    // backend-user connection) and terminate auth against the stored
    // verifier. Unknown/NOLOGIN roles proceed against dummy material
    // so password-mode failures are indistinguishable from a bad
    // password. Trust mode has no password to fail, so it keeps the
    // explicit does-not-exist refusal there.
    let mut role_info: Option<RoleAuthInfo> = None;
    let mut auth_user: Option<String> = None;
    if params.user != cfg.user {
        role_info = fetch_role_auth_info(&cluster, &cfg, &params.user).await;
        if cfg.auth == AuthMode::Trust {
            match &role_info {
                Some(info) if info.login => {
                    auth_user = Some(params.user.clone());
                }
                _ => {
                    let _ = proto::write_raw(
                        &mut stream,
                        &proto::msg_error_response(
                            "28000",
                            "FATAL",
                            &format!("role \"{}\" does not exist", params.user),
                        ),
                    )
                    .await;
                    return Ok(());
                }
            }
        } else if matches!(&role_info, Some(info) if info.login) {
            auth_user = Some(params.user.clone());
        }
    }
    let read_only_role = role_info
        .as_ref()
        .is_some_and(|i| i.login && !i.superuser && !i.has_write);

    // ---- consistency from startup options (validated eagerly) ----
    let mut consistency = Consistency::ReadYourWrites;
    if let Some(v) = extract_consistency_option(&params.options) {
        match Consistency::parse(&v) {
            Some(c) => consistency = c,
            None => {
                let _ = proto::write_raw(
                    &mut stream,
                    &proto::msg_error_response(
                        "08P01",
                        "FATAL",
                        &format!("invalid esuyo.consistency value \"{v}\""),
                    ),
                )
                .await;
                return Ok(());
            }
        }
    }

    let password = if known_user {
        cfg.password.clone().unwrap_or_default()
    } else {
        mock_gateway_password(cfg.password.as_deref().unwrap_or_default(), &params.user)
    };

    // M-4 / B3 (round 4): no pre-auth reservation or sleep. The
    // credential exchange below runs immediately, so a correct
    // password succeeds at once no matter what wrong attempts from
    // this IP are queued; only a verified failure claims a delay,
    // via `write_auth_failure`, before its error is sent. Trust
    // mode has no password to guess.
    let throttled = cfg.auth != AuthMode::Trust && cluster.auth_throttle.enabled();

    // ---- auth termination ----
    match cfg.auth {
        AuthMode::Trust => {
            if !peer.ip().is_loopback() {
                let _ = proto::write_raw(
                    &mut stream,
                    &proto::msg_error_response(
                        "28000",
                        "FATAL",
                        "trust authentication is only permitted from loopback",
                    ),
                )
                .await;
                return Ok(());
            }
            proto::write_raw(&mut stream, &proto::msg_authentication_ok())
                .await
                .map_err(|_| GwError::Closed)?;
        }
        AuthMode::Cleartext => {
            proto::write_raw(&mut stream, &proto::msg_authentication_cleartext())
                .await
                .map_err(|_| GwError::Closed)?;
            let cleartext_ok = |got: &str| -> bool {
                match &role_info {
                    Some(info) if info.login && auth_user.is_some() => {
                        !info.verifier.is_empty()
                            && crate::sql::roles::verify_cleartext(&info.verifier, got.as_bytes())
                    }
                    _ => {
                        auth_user.is_none()
                            && crate::sql::roles::cleartext_password_matches(
                                &password,
                                got.as_bytes(),
                            )
                    }
                }
            };
            match read_password(&mut stream, AUTH_FRAME_BYTES, auth_deadline).await {
                Some(got) if cleartext_ok(&got) => {
                    let _ = proto::write_raw(&mut stream, &proto::msg_authentication_ok()).await;
                }
                _ => {
                    write_auth_failure(
                        &mut stream,
                        &cluster.auth_throttle,
                        throttled,
                        peer.ip(),
                        &params.user,
                        "28P01",
                        &format!(
                            "password authentication failed for user \"{}\"",
                            params.user
                        ),
                        &permit_slot,
                    )
                    .await;
                    return Ok(());
                }
            }
        }
        AuthMode::Md5 => {
            let rb = match proto::random_bytes(4) {
                Ok(b) => b,
                Err(_) => {
                    let _ = proto::write_raw(
                        &mut stream,
                        &proto::msg_error_response(
                            "28000",
                            "FATAL",
                            "gateway cannot generate authentication salt",
                        ),
                    )
                    .await;
                    return Ok(());
                }
            };
            let mut salt = [0u8; 4];
            salt.copy_from_slice(&rb[..4.min(rb.len())]);
            proto::write_raw(&mut stream, &proto::msg_authentication_md5(&salt))
                .await
                .map_err(|_| GwError::Closed)?;
            let expected = match &role_info {
                Some(info) if info.login && auth_user.is_some() && !info.md5_hex.is_empty() => {
                    crate::sql::roles::md5_wire_response(&info.md5_hex, &salt)
                }
                Some(_) => {
                    // Unknown/passwordless role: dummy expected value
                    // (same failure path as a bad password).
                    crate::sql::roles::md5_wire_response("00000000000000000000000000000000", &salt)
                }
                None => md5_password_response(&cfg.user, &password, &salt),
            };
            match read_password(&mut stream, AUTH_FRAME_BYTES, auth_deadline).await {
                Some(got) if crate::rng::constant_time_eq(got.as_bytes(), expected.as_bytes()) => {
                    let _ = proto::write_raw(&mut stream, &proto::msg_authentication_ok()).await;
                }
                _ => {
                    write_auth_failure(
                        &mut stream,
                        &cluster.auth_throttle,
                        throttled,
                        peer.ip(),
                        &params.user,
                        "28P01",
                        &format!(
                            "password authentication failed for user \"{}\"",
                            params.user
                        ),
                        &permit_slot,
                    )
                    .await;
                    return Ok(());
                }
            }
        }
        AuthMode::Scram => {
            if cfg.password.is_none() && auth_user.is_none() {
                let _ = proto::write_raw(
                    &mut stream,
                    &proto::msg_error_response(
                        "28000",
                        "FATAL",
                        "gateway SCRAM authentication requires a configured password",
                    ),
                )
                .await;
                return Ok(());
            }
            proto::write_raw(&mut stream, &proto::msg_authentication_sasl())
                .await
                .map_err(|_| GwError::Closed)?;
            let (mech, initial) =
                match read_frame_payload(&mut stream, AUTH_FRAME_BYTES, auth_deadline).await {
                    Some(p) => {
                        let mut pos = 0;
                        let mech = read_cstr(&p, &mut pos).unwrap_or_default();
                        let data = if p.len() >= pos + 4 {
                            let n = i32::from_be_bytes(p[pos..pos + 4].try_into().unwrap_or([0; 4]))
                                as usize;
                            p.get(pos + 4..pos + 4 + n).unwrap_or(&[]).to_vec()
                        } else {
                            Vec::new()
                        };
                        (mech, data)
                    }
                    None => return Ok(()),
                };
            if mech != "SCRAM-SHA-256" {
                let _ = proto::write_raw(
                    &mut stream,
                    &proto::msg_error_response(
                        "28000",
                        "FATAL",
                        "SCRAM-SHA-256 is the only supported SASL mechanism",
                    ),
                )
                .await;
                return Ok(());
            }
            let Some((gs2, bare, scram_user, nonce)) = proto::parse_client_first(&initial) else {
                let _ = proto::write_raw(
                    &mut stream,
                    &proto::msg_error_response(
                        "28000",
                        "FATAL",
                        "malformed SCRAM client-first message",
                    ),
                )
                .await;
                return Ok(());
            };
            // Empty SCRAM username = use the startup-packet user.
            // A mismatched SCRAM username must NOT be refused early
            // (28000): it runs the exchange against dummy/mock
            // credentials and fails 28P01 through the throttle at
            // verification, like any other wrong password (M-3 +
            // roles indistinguishable failures).
            let scram_mismatch = !scram_user.is_empty() && scram_user != params.user;
            let eff_password = if scram_mismatch {
                mock_gateway_password(cfg.password.as_deref().unwrap_or_default(), &scram_user)
            } else {
                password.clone()
            };
            let server_first_result = match &role_info {
                Some(info) if info.login && auth_user.is_some() && !scram_mismatch => {
                    let parts = crate::sql::roles::parse_verifier(&info.verifier)
                        .unwrap_or_else(crate::Engine::dummy_scram_parts);
                    proto::scram_server_first_verifier(
                        &parts.salt,
                        parts.iterations,
                        &parts.stored_key,
                        &parts.server_key,
                        &nonce,
                        &bare,
                        &gs2,
                    )
                }
                Some(_) => {
                    // Unknown/NOLOGIN/passwordless role: dummy
                    // verifier, same failure path as a bad password.
                    let parts = crate::Engine::dummy_scram_parts();
                    proto::scram_server_first_verifier(
                        &parts.salt,
                        parts.iterations,
                        &parts.stored_key,
                        &parts.server_key,
                        &nonce,
                        &bare,
                        &gs2,
                    )
                }
                None => proto::scram_server_first(&eff_password, &nonce, &bare, &gs2),
            };
            let (server_first, state) = match server_first_result {
                Ok(v) => v,
                Err(_) => {
                    let _ = proto::write_raw(
                        &mut stream,
                        &proto::msg_error_response(
                            "28000",
                            "FATAL",
                            "gateway cannot generate authentication nonce",
                        ),
                    )
                    .await;
                    return Ok(());
                }
            };
            proto::write_raw(
                &mut stream,
                &proto::msg_authentication_sasl_continue(&server_first),
            )
            .await
            .map_err(|_| GwError::Closed)?;
            let final_msg =
                match read_frame_payload(&mut stream, AUTH_FRAME_BYTES, auth_deadline).await {
                    Some(p) => p,
                    None => return Ok(()),
                };
            match proto::scram_verify_client_final2(&state, &server_first, &final_msg) {
                Some(server_final) => {
                    let _ = proto::write_raw(
                        &mut stream,
                        &proto::msg_authentication_sasl_final(&server_final),
                    )
                    .await;
                    let _ = proto::write_raw(&mut stream, &proto::msg_authentication_ok()).await;
                }
                None => {
                    write_auth_failure(
                        &mut stream,
                        &cluster.auth_throttle,
                        throttled,
                        peer.ip(),
                        &params.user,
                        "28P01",
                        &format!(
                            "password authentication failed for user \"{}\"",
                            params.user
                        ),
                        &permit_slot,
                    )
                    .await;
                    return Ok(());
                }
            }
        }
    }

    if cfg.auth != AuthMode::Trust {
        cluster
            .auth_throttle
            .record_success(peer.ip(), &params.user);
    }

    // ---- session identity + greeting ----
    let (pid, secret) = match pid_alloc.alloc() {
        Some(pair) => pair,
        None => {
            let _ = proto::write_raw(
                &mut stream,
                &proto::msg_error_response(
                    "28000",
                    "FATAL",
                    "gateway cannot allocate a backend key",
                ),
            )
            .await;
            return Ok(());
        }
    };
    {
        let mut reg = registry.lock().await;
        reg.insert(pid, (secret, None));
    }
    let mut greeting: Vec<u8> = Vec::new();
    greeting.extend_from_slice(&proto::msg_parameter_status("server_version", "16.0"));
    greeting.extend_from_slice(&proto::msg_parameter_status("server_encoding", "UTF8"));
    greeting.extend_from_slice(&proto::msg_parameter_status(
        "client_encoding",
        params.client_encoding.as_deref().unwrap_or("UTF8"),
    ));
    greeting.extend_from_slice(&proto::msg_parameter_status(
        "application_name",
        params.application_name.as_deref().unwrap_or(""),
    ));
    // Reported GUC, as PostgreSQL sends at startup: the client's
    // own SUPERUSER attribute (catalog role fetched above), or the
    // configured gateway user when no catalog role authenticated.
    let client_is_superuser = role_info
        .as_ref()
        .map(|info| info.superuser)
        .unwrap_or_else(|| params.user == cfg.user);
    greeting.extend_from_slice(&proto::msg_parameter_status(
        "is_superuser",
        if client_is_superuser { "on" } else { "off" },
    ));
    greeting.extend_from_slice(&proto::msg_parameter_status("DateStyle", "ISO, MDY"));
    greeting.extend_from_slice(&proto::msg_parameter_status("integer_datetimes", "on"));
    greeting.extend_from_slice(&proto::msg_parameter_status(
        "standard_conforming_strings",
        "on",
    ));
    greeting.extend_from_slice(&proto::msg_backend_key_data(pid, secret));
    greeting.extend_from_slice(&proto::msg_ready_for_query(b'I'));
    if proto::write_raw(&mut stream, &greeting).await.is_err() {
        registry.lock().await.remove(&pid);
        return Ok(());
    }

    let _ = stream.set_nodelay(true);
    let (read_half, mut write) = stream.into_split();
    let mut read = tokio::io::BufReader::with_capacity(64 * 1024, read_half);

    let mut session = Session {
        cluster,
        cfg,
        registry: registry.clone(),
        backends: HashMap::new(),
        backend_stmt_hashes: HashMap::new(),
        statements: HashMap::new(),
        portals: HashMap::new(),
        tx_status: b'I',
        tx_pin: None,
        listen_pin: None,
        listen_lost: false,
        consistency,
        last_write_seq: 0,
        session_sets: Vec::new(),
        backend_sets_applied: HashMap::new(),
        start_params: BackendStartParams {
            database: params.database.clone(),
            application_name: params.application_name.clone(),
            // Round 2 (F1): validated direct timeout parameters
            // ride along as backend `-c` options (the gateway
            // drops unknown direct parameters by design; these are
            // the ones it accepted above, so they must not vanish).
            options: {
                let mut o = filter_options(&params.options);
                for (name, value) in &params.timeout_params {
                    if !o.is_empty() {
                        o.push(' ');
                    }
                    o.push_str(&format!("-c {name}={value}"));
                }
                o
            },
            client_encoding: params.client_encoding.clone(),
        },
        secret,
        pid,
        spread_counter: 0x2545_F491_4F6C_DD1D,
        attempt_saw_error: false,
        awaiting_sync: None,
        pending_sync_virtual: false,
        auth_user,
        read_only_role,
    };

    // ---- batch loop ----
    let result = session.run(&mut read, &mut write).await;

    // ---- cleanup (no leaked tasks: backends closed here) ----
    registry.lock().await.remove(&pid);
    for (_, mut conn) in session.backends.drain() {
        conn.close().await;
    }
    result
}

/// Send an authentication-failure response, charging the throttle
/// delay for the verified failure first (round-4 B3 design: only
/// failing attempts pay; a correct password never reaches here).
/// When the per-IP queue of delayed failures is full, the failure
/// is refused immediately with the standard too-many-attempts error
/// (`53300`) and no task is held sleeping.
async fn write_auth_failure<W>(
    stream: &mut W,
    throttle: &crate::auth_throttle::AuthThrottle,
    throttled: bool,
    peer_ip: std::net::IpAddr,
    user: &str,
    code: &str,
    message: &str,
    permit_slot: &PermitSlot,
) where
    W: tokio::io::AsyncWrite + Unpin,
{
    if throttled {
        match throttle.claim_failure(peer_ip, user) {
            crate::auth_throttle::FailureDecision::Delayed(wait, permit) => {
                if !wait.is_zero() {
                    if let Ok(mut g) = permit_slot.lock() {
                        let _ = g.take();
                    }
                    tokio::time::sleep(wait).await;
                }
                drop(permit);
            }
            crate::auth_throttle::FailureDecision::DropAfter(wait) => {
                if let Ok(mut g) = permit_slot.lock() {
                    let _ = g.take();
                }
                tokio::time::sleep(wait).await;
                return;
            }
        }
    }
    let _ = proto::write_raw(stream, &proto::msg_error_response(code, "FATAL", message)).await;
}

async fn read_password<R>(
    reader: &mut R,
    max_frame: usize,
    deadline: tokio::time::Instant,
) -> Option<String>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let frame = tokio::time::timeout_at(deadline, proto::read_frame(reader, max_frame))
        .await
        .ok()?
        .ok()
        .flatten()?;
    let (tag, payload) = frame;
    if tag != b'p' {
        return None;
    }
    let mut pos = 0;
    read_cstr(&payload, &mut pos)
}

async fn read_frame_payload<R>(
    reader: &mut R,
    max_frame: usize,
    deadline: tokio::time::Instant,
) -> Option<Vec<u8>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    match tokio::time::timeout_at(deadline, proto::read_frame(reader, max_frame)).await {
        Ok(Ok(Some((b'p', payload)))) => Some(payload),
        _ => None,
    }
}

// ---------------------------------------------------------------------
// Batch reading
// ---------------------------------------------------------------------

/// Number of terminal backend responses a Flush-terminated batch
/// (`Parse|Bind|Describe|Execute|Close … Flush`, no `Sync`)
/// produces: one per Parse (`ParseComplete`), Bind
/// (`BindComplete`), Describe (the `RowDescription`/`NoData`, not
/// the preceding `ParameterDescription`), Execute
/// (`CommandComplete`/`PortalSuspended`) and Close
/// (`CloseComplete`). An `ErrorResponse` also terminates its
/// message — and, extended-protocol error recovery being what it
/// is, ends the batch there (the backend sends nothing more until
/// the client's `Sync`).
fn expected_terminals(msgs: &[FrontendMsg]) -> usize {
    msgs.iter()
        .filter(|m| matches!(m.tag, b'P' | b'B' | b'D' | b'E' | b'C'))
        .count()
}

fn is_terminal_tag(tag: u8) -> bool {
    // 'I' is EmptyQueryResponse: executing an empty statement answers it
    // instead of CommandComplete. Without it a Flush-terminated batch
    // whose Execute is empty never reaches `expected` terminals and the
    // relay hangs waiting for another backend message.
    matches!(tag, b'1' | b'2' | b'3' | b'T' | b'n' | b's' | b'C' | b'I')
}

/// Whether a batch closes with a `Sync` (or is a simple `Query`),
/// so the backend answers it with `ReadyForQuery`.
fn batch_sync_terminated(msgs: &[FrontendMsg]) -> bool {
    msgs.iter().any(|m| matches!(m.tag, b'S' | b'Q'))
}

/// Whether every message is a mere `Flush`/`Sync` (nothing that
/// executes): such batches only make sense on the backend whose
/// error-skip state (or virtual unsynced state) they close.
fn batch_sync_only(msgs: &[FrontendMsg]) -> bool {
    !msgs.is_empty() && msgs.iter().all(|m| matches!(m.tag, b'S' | b'H'))
}

async fn read_batch<R>(
    reader: &mut R,
    max_frame: usize,
    idle_timeout_secs: u64,
) -> GwResult<Option<Vec<FrontendMsg>>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut msgs: Vec<FrontendMsg> = Vec::new();
    loop {
        let frame = if idle_timeout_secs > 0 {
            let dur = Duration::from_secs(idle_timeout_secs);
            match tokio::time::timeout(dur, proto::read_frame(reader, max_frame)).await {
                Ok(f) => f?,
                Err(_) => {
                    if msgs.is_empty() {
                        return Ok(None); // idle at batch boundary: close
                    }
                    return Err(GwError::Protocol("idle timeout mid-batch".into()));
                }
            }
        } else {
            proto::read_frame(reader, max_frame).await?
        };
        let (tag, payload) = match frame {
            Some(f) => f,
            None => {
                if msgs.is_empty() {
                    return Ok(None);
                }
                return Err(GwError::Closed);
            }
        };
        let raw = proto::frame_bytes(tag, &payload);
        let terminate = tag == b'X';
        msgs.push(FrontendMsg { tag, payload, raw });
        if terminate || tag == b'Q' || tag == b'S' {
            return Ok(Some(msgs));
        }
        // A Flush ends the batch too. Pipelined clients (psycopg
        // pipeline mode, pgjdbc) Flush after each execute and then
        // wait for that execute's responses *without* a Sync: a
        // batch that only ends at Sync deadlocks against them (the
        // gateway waits for more client frames, the client waits
        // for responses). This also covers pgjdbc's COPY shape
        // (Flush after Execute, then CopyData once CopyInResponse
        // arrives), which the copy-in pump in attempt_on_node
        // needs. Further client frames stay buffered for the next
        // batch; the relay ends a Flush-terminated batch when
        // every executed message has produced its terminal
        // response (see expected_terminals).
        if tag == b'H' {
            return Ok(Some(msgs));
        }
    }
}

// ---------------------------------------------------------------------
// Planning: classification, statement/portal bookkeeping
// ---------------------------------------------------------------------

/// Combine per-statement classes into a routing decision. Any write
/// or plain BEGIN makes the batch leader-bound; BEGIN READ ONLY stays
/// read-routed; session statements ride along on any node.
fn combine(acc: RouteDecision, class: Class) -> RouteDecision {
    match class {
        Class::Write | Class::Begin { read_only: false } | Class::Commit | Class::Rollback => {
            RouteDecision::LeaderBound
        }
        Class::Begin { read_only: true } | Class::Session | Class::Read => {
            if acc == RouteDecision::Other {
                RouteDecision::ReadRoute
            } else {
                acc
            }
        }
    }
}

impl Session {
    /// Whether executing `sql` would change the client session's
    /// identity to someone other than the gateway-authenticated
    /// user. The gateway applies the authenticated role itself on
    /// every backend connection (whose engine login user is the
    /// backend user), so a forwarded `SET SESSION AUTHORIZATION
    /// <backend-user>` / `... DEFAULT` / `RESET SESSION
    /// AUTHORIZATION` would escalate the client to the backend
    /// identity. Returns the offending target label when refused.
    fn identity_violation_for(&self, sql: &str) -> Option<String> {
        let client_user = self
            .auth_user
            .clone()
            .unwrap_or_else(|| self.cfg.user.clone());
        match session_authorization_target(sql)? {
            SessionAuthorization::Named(name) => {
                if name.eq_ignore_ascii_case(&client_user) {
                    None
                } else {
                    Some(name)
                }
            }
            // `DISCARD ALL` is allowed through: the backend resets
            // identity to its session login user, which the FLOOR
            // application rebased to this client — never to the
            // backend user — and the recorded session SETs are
            // cleared in `record_session_set`.
            SessionAuthorization::DiscardAll => None,
            SessionAuthorization::DefaultRestore => {
                if self.cfg.backend_user.eq_ignore_ascii_case(&client_user) {
                    None
                } else {
                    Some("DEFAULT".to_string())
                }
            }
            // Opens like an identity change but the shared
            // tokenizer cannot reduce it to one exact form: fail
            // closed (the engine would tokenize it the same way,
            // but no client statement needs this shape).
            SessionAuthorization::Malformed => Some("DEFAULT".to_string()),
        }
    }

    fn record_session_set(&mut self, sql: &str) {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        if trimmed.is_empty() {
            return;
        }
        // `DISCARD ALL` forgets every recorded session SET (the
        // backend discards them too) and resets the per-backend
        // applied counts so a later SET replays from the start.
        if matches!(
            crate::sql::roles::session_authorization_form(trimmed),
            Ok(Some(crate::sql::roles::SsaForm::DiscardAll))
        ) {
            self.session_sets.clear();
            for applied in self.backend_sets_applied.values_mut() {
                *applied = 0;
            }
            return;
        }
        // A literal `SELECT set_config('name', 'value', false)` is
        // session state too (#176): record it as the equivalent SET
        // so it replays onto a fresh/switched backend like a client
        // SET does. Transaction-local (`true`) and non-literal forms
        // are not replayable and are skipped.
        if let Some((name, value)) = parse_literal_set_config(trimmed) {
            let synthetic = format!("SET {} = '{}'", name, value.replace('\'', "''"));
            if !self
                .session_sets
                .last()
                .is_some_and(|s| s.eq_ignore_ascii_case(&synthetic))
            {
                self.session_sets.push(synthetic);
            }
            return;
        }
        // Only SET/RESET carry replayable session state. DISCARD /
        // DEALLOCATE are recorded nowhere: replaying DISCARD ALL
        // onto an existing backend would wipe its prepared
        // statements behind the gateway's back (hashes would desync),
        // and a fresh backend has nothing to discard. (Phase 7e.)
        let word_end = trimmed
            .find(|c: char| !(c.is_ascii_alphabetic() || c == '_'))
            .unwrap_or(trimmed.len());
        let word = &trimmed[..word_end];
        if !word.eq_ignore_ascii_case("SET") && !word.eq_ignore_ascii_case("RESET") {
            return;
        }
        // Identity statements are owned by the gateway (it applies
        // the authenticated role itself via SET SESSION AUTHORIZATION
        // on each backend connection). Recording a client-supplied
        // SET ROLE / SET SESSION AUTHORIZATION would replay a forged
        // identity onto fresh backends after that auth step; the
        // backend also refuses forgeries, but fail closed here too
        // and never replay client identity changes. The shared
        // engine-tokenizer classification decides (covers comment
        // placements the hand scan below would miss); anything it
        // flags, or cannot reduce to one exact form, is never
        // recorded.
        match crate::sql::roles::session_authorization_form(trimmed) {
            Ok(Some(_)) => return,
            Err(()) => return,
            Ok(None) => {}
        }
        {
            let rest = trimmed[word_end..].trim_start();
            let rest_end = rest
                .find(|c: char| !(c.is_ascii_alphabetic() || c == '_'))
                .unwrap_or(rest.len());
            let second = &rest[..rest_end];
            if second.eq_ignore_ascii_case("role") || second.eq_ignore_ascii_case("session") {
                return;
            }
        }
        // Append-only, coalescing only *consecutive* duplicates:
        // SET x='a'; SET x='b'; SET x='a' must replay ending at 'a',
        // which the old anywhere-dedup broke ('a' was dropped).
        if self
            .session_sets
            .last()
            .is_some_and(|s| s.eq_ignore_ascii_case(trimmed))
        {
            return;
        }
        self.session_sets.push(trimmed.to_string());
    }

    /// Apply a DEALLOCATE/DISCARD effect to the client-visible
    /// statement registry (plan time, mirroring Close handling).
    fn apply_stmt_invalidation(&mut self, eff: &StmtInvalidation) {
        match eff {
            StmtInvalidation::All => self.statements.clear(),
            StmtInvalidation::Name(n) => {
                self.statements.remove(n);
            }
        }
    }

    /// Walk one batch: record/forget statements and portals, compute
    /// the routing plan.
    fn plan_batch(&mut self, msgs: &[FrontendMsg]) -> BatchPlan {
        let mut plan = BatchPlan::default();
        let mut saw_write = false;
        let mut any_virtual_ref = false;
        let mut any_nonvirtual_exec = false;
        let mut any_exec = false;
        // Portals bound by *this* batch live wherever this batch
        // lands; portals bound earlier pin Execute/Describe to
        // their recorded node (see b'E'/b'D' below).
        let mut bound_portals: HashSet<String> = HashSet::new();
        // Named Parses already seen in this batch (#654): a second
        // Parse of the same name duplicates the first even though
        // the first insert is what put the name in the registry.
        let mut parsed_in_batch: HashSet<String> = HashSet::new();

        for msg in msgs {
            match msg.tag {
                b'P' => {
                    plan.has_parse = true;
                    if let Some((name, query)) = parse_parse(&msg.payload) {
                        let class = classify_one(&query);
                        if matches!(class, Class::Write | Class::Begin { read_only: false }) {
                            saw_write = true;
                        }
                        let hint = extract_hint(&query);
                        let virtual_kind = detect_virtual(&query);
                        // #654: a named Parse duplicating a live logical
                        // statement is rejected 42P05 by PostgreSQL and
                        // the original definition survives. Record the
                        // duplicate for the scrub gate, and keep the
                        // ORIGINAL registry entry: no overwrite, no
                        // session-set recording and no invalidation
                        // effect from the rejected query. (A Close
                        // earlier in this batch removes the name from
                        // the registry first, so Close-then-Parse is
                        // not a duplicate; the unnamed Parse replaces
                        // freely, as in PostgreSQL.)
                        let dup_named = !name.is_empty() && self.statements.contains_key(&name);
                        // #654 round 3 (B3): a named Parse issued
                        // while the session transaction is aborted
                        // is rejected 25P02 by PostgreSQL (and the
                        // backend), so it creates no statement and
                        // must not enter the logical registry —
                        // registering it poisoned the name after
                        // ROLLBACK (the post-rollback probe then
                        // replayed the never-landed definition,
                        // described it Live, and answered 42P05
                        // forever). Names already registered keep
                        // their duplicate treatment above/below (the
                        // forwarded batch answers 25P02 there, as
                        // PostgreSQL does); tx-end commands stay
                        // registrable, matching the backend gate.
                        let suppress_insert = self.tx_status == b'E'
                            && !name.is_empty()
                            && !dup_named
                            && !is_tx_end_sql(&query);
                        if dup_named {
                            plan.parse_occurrences.push(None);
                            plan.dup_named_parses.insert(name.clone());
                            if !parsed_in_batch.contains(&name) {
                                plan.preexisting_dup_parses.insert(name.clone());
                            }
                            let orig_virtual = self
                                .statements
                                .get(&name)
                                .and_then(|r| r.virtual_kind.clone())
                                .is_some();
                            if orig_virtual || virtual_kind.is_some() {
                                plan.dup_virtual_parse = true;
                            }
                        }
                        if !name.is_empty() {
                            parsed_in_batch.insert(name.clone());
                        }
                        if suppress_insert {
                            plan.parse_occurrences.push(None);
                        }
                        if !dup_named && !suppress_insert {
                            if virtual_kind.is_none()
                                && (matches!(class, Class::Session)
                                    || (query.len() < 512
                                        && query.to_ascii_lowercase().contains("set_config")))
                            {
                                self.record_session_set(&query);
                            }
                            let invalidation = stmt_invalidation(&query);
                            let qhash = hash_str(&query);
                            plan.parse_occurrences.push(Some((name.clone(), qhash)));
                            self.statements.insert(
                                name.clone(),
                                RecordedStmt {
                                    frame: msg.raw.clone(),
                                    hash: qhash,
                                    class,
                                    hint,
                                    virtual_kind,
                                    sql: query,
                                },
                            );
                            if let Some(eff) = invalidation {
                                self.apply_stmt_invalidation(&eff);
                            }
                        }
                        plan.decision = combine(plan.decision, class);
                        if plan.hint.is_none() {
                            plan.hint = hint;
                        }
                    } else {
                        plan.parse_occurrences.push(None);
                        plan.decision = RouteDecision::LeaderBound;
                    }
                }
                b'B' => {
                    if let Some((portal, stmt)) = parse_bind(&msg.payload) {
                        if let Some(rec) = self.statements.get(&stmt) {
                            if matches!(rec.class, Class::Write | Class::Begin { read_only: false })
                            {
                                saw_write = true;
                            }
                            plan.decision = combine(plan.decision, rec.class);
                            if plan.hint.is_none() {
                                plan.hint = rec.hint;
                            }
                            if rec.virtual_kind.is_some() {
                                any_virtual_ref = true;
                            }
                        } else {
                            // Unknown statement: let the backend produce
                            // the error (leader is the safe route).
                            plan.decision = RouteDecision::LeaderBound;
                        }
                        bound_portals.insert(portal.clone());
                        self.portals.insert(
                            portal,
                            PortalInfo {
                                statement: stmt,
                                node: None,
                                suspended: false,
                            },
                        );
                    }
                }
                b'D' => {
                    if let Some((kind, name)) = parse_describe(&msg.payload) {
                        // Describe-portal of a portal bound by an
                        // earlier batch: the portal lives only on
                        // its recorded node.
                        if kind == b'P' && !bound_portals.contains(&name) {
                            if let Some(p) = self.portals.get(&name) {
                                plan.portal_pin = p.node;
                            }
                        }
                        let stmt_name = if kind == b'P' {
                            self.portals
                                .get(&name)
                                .map(|p| p.statement.clone())
                                .unwrap_or_default()
                        } else {
                            name.clone()
                        };
                        if let Some(rec) = self.statements.get(&stmt_name) {
                            if rec.virtual_kind.is_some() {
                                any_virtual_ref = true;
                            }
                        }
                    }
                }
                b'E' => {
                    plan.executes = true;
                    if let Some((portal, _)) = parse_execute(&msg.payload) {
                        any_exec = true;
                        plan.execute_portal = Some(portal.clone());
                        let stmt_name = self
                            .portals
                            .get(&portal)
                            .map(|p| p.statement.clone())
                            .unwrap_or_default();
                        // Bound by an earlier batch (suspended or
                        // not): the portal exists only on its
                        // recorded node, so pin there. Bound by
                        // this batch: the forwarded Bind creates
                        // it wherever this batch lands.
                        if !bound_portals.contains(&portal) {
                            if let Some(p) = self.portals.get(&portal) {
                                plan.portal_pin = p.node;
                            }
                        }
                        match self.statements.get(&stmt_name) {
                            Some(rec) => {
                                if plan.identity_violation.is_none() {
                                    plan.identity_violation = self.identity_violation_for(&rec.sql);
                                }
                                if matches!(
                                    rec.class,
                                    Class::Write | Class::Begin { read_only: false }
                                ) {
                                    saw_write = true;
                                }
                                plan.decision = combine(plan.decision, rec.class);
                                if plan.hint.is_none() {
                                    plan.hint = rec.hint;
                                }
                                if rec.virtual_kind.is_none() {
                                    any_nonvirtual_exec = true;
                                }
                            }
                            None => {
                                any_nonvirtual_exec = true;
                                plan.decision = RouteDecision::LeaderBound;
                            }
                        }
                    }
                }
                b'C' => {
                    if let Some((kind, name)) = parse_close(&msg.payload) {
                        match kind {
                            b'S' => {
                                self.statements.remove(&name);
                            }
                            b'P' => {
                                self.portals.remove(&name);
                            }
                            _ => {}
                        }
                    }
                }
                b'Q' => {
                    plan.executes = true;
                    let text = parse_query(&msg.payload).unwrap_or_default();
                    let virtual_kind = detect_virtual(&text);
                    if virtual_kind.is_some() {
                        plan.virtual_batch = true;
                        any_virtual_ref = true;
                    }
                    if plan.hint.is_none() {
                        plan.hint = extract_hint(&text);
                    }
                    // Per-piece classification (classify_query collapses
                    // any tx control to Write, which would defeat
                    // BEGIN READ ONLY replica pinning).
                    let pieces = split_statements(&text);
                    if pieces.is_empty() {
                        plan.decision = combine(plan.decision, Class::Read);
                    }
                    for piece in &pieces {
                        if plan.identity_violation.is_none() {
                            plan.identity_violation = self.identity_violation_for(piece);
                        }
                        let c = classify_one(piece);
                        if matches!(c, Class::Write | Class::Begin { read_only: false }) {
                            saw_write = true;
                        }
                        if virtual_kind.is_none()
                            && (matches!(c, Class::Session)
                                || (piece.len() < 512
                                    && piece.to_ascii_lowercase().contains("set_config")))
                        {
                            self.record_session_set(piece);
                        }
                        if let Some(eff) = stmt_invalidation(piece) {
                            self.apply_stmt_invalidation(&eff);
                        }
                        plan.decision = combine(plan.decision, c);
                    }
                }
                b'p' => {
                    saw_write = true;
                    plan.decision = RouteDecision::LeaderBound;
                }
                _ => {}
            }
        }

        if plan.decision == RouteDecision::Other {
            // Close/Sync/Flush-only batch (e.g. tokio-postgres closes
            // the statement after every execute): a no-op on any
            // backend; send it to the leader uncounted rather than
            // paying replica verification for it.
            plan.decision = RouteDecision::LeaderBound;
        }
        if !plan.virtual_batch && any_virtual_ref && !(any_exec && any_nonvirtual_exec) {
            plan.virtual_batch = true;
        }
        plan.write_violation = self.read_only_role && saw_write;
        plan.listen_cmd = batch_listen_cmd(msgs);
        plan
    }

    fn effective_consistency(&self, plan: &BatchPlan) -> Consistency {
        match plan.hint {
            Some(Hint::Leader) => Consistency::Leader,
            Some(Hint::Eventual) => Consistency::Eventual,
            Some(Hint::Seq(n)) => Consistency::Seq(n),
            None => self.consistency,
        }
    }
}

// ---------------------------------------------------------------------
// Virtual (gateway-answered) queries
// ---------------------------------------------------------------------

struct VirtualResult {
    columns: Vec<(String, u32)>, // empty = NoData (SET/RESET)
    rows: Vec<Vec<Option<Vec<u8>>>>,
    tag: String,
}

impl Session {
    async fn virtual_result(&mut self, kind: &VirtualQuery) -> Result<VirtualResult, String> {
        match kind {
            VirtualQuery::ConsistencyShow => Ok(VirtualResult {
                columns: vec![("esuyo.consistency".to_string(), 25)],
                rows: vec![vec![Some(self.consistency.as_str().into_bytes())]],
                tag: "SHOW".to_string(),
            }),
            VirtualQuery::ConsistencySet(Some(mode)) => {
                self.consistency = *mode;
                Ok(VirtualResult {
                    columns: Vec::new(),
                    rows: Vec::new(),
                    tag: "SET".to_string(),
                })
            }
            VirtualQuery::ConsistencySet(None) => Err(
                "invalid value for parameter \"esuyo.consistency\": expected \
                 eventual, read_your_writes, leader or seq:<n>"
                    .to_string(),
            ),
            VirtualQuery::ConsistencyReset => {
                self.consistency = Consistency::ReadYourWrites;
                Ok(VirtualResult {
                    columns: Vec::new(),
                    rows: Vec::new(),
                    tag: "RESET".to_string(),
                })
            }
            VirtualQuery::GatewayShow | VirtualQuery::GatewayStatus => {
                let text = self.cluster.summary_text().await;
                Ok(VirtualResult {
                    columns: vec![("esuyo_gateway".to_string(), 25)],
                    rows: vec![vec![Some(text.into_bytes())]],
                    tag: if matches!(kind, VirtualQuery::GatewayShow) {
                        "SHOW".to_string()
                    } else {
                        "SELECT 1".to_string()
                    },
                })
            }
            VirtualQuery::GatewayNodes => {
                let infos = self.cluster.snapshot().await;
                let mut rows = Vec::new();
                for i in &infos {
                    rows.push(vec![
                        Some(i.spec.label().into_bytes()),
                        Some(
                            i.role
                                .map(|r| r.as_str().to_string())
                                .unwrap_or_else(|| "unknown".to_string())
                                .into_bytes(),
                        ),
                        Some(if i.healthy {
                            b"t".to_vec()
                        } else {
                            b"f".to_vec()
                        }),
                        Some(i.applied_seq.to_string().into_bytes()),
                        Some(i.lag_records.to_string().into_bytes()),
                        Some(i.reads.to_string().into_bytes()),
                        Some(i.writes.to_string().into_bytes()),
                    ]);
                }
                let count = rows.len();
                Ok(VirtualResult {
                    columns: vec![
                        ("node".to_string(), 25),
                        ("role".to_string(), 25),
                        ("healthy".to_string(), 16),
                        ("applied_seq".to_string(), 20),
                        ("lag_records".to_string(), 20),
                        ("reads".to_string(), 20),
                        ("writes".to_string(), 20),
                    ],
                    rows,
                    tag: format!("SELECT {count}"),
                })
            }
        }
    }

    /// Answer a simple-query virtual statement.
    async fn answer_simple_virtual<W>(&mut self, write: &mut W, kind: &VirtualQuery) -> GwResult<()>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        let mut out: Vec<u8> = Vec::new();
        match self.virtual_result(kind).await {
            Ok(res) => {
                if !res.columns.is_empty() {
                    out.extend_from_slice(&proto::msg_row_description(&res.columns));
                    for row in &res.rows {
                        out.extend_from_slice(&proto::msg_data_row(row));
                    }
                }
                out.extend_from_slice(&proto::msg_command_complete(&res.tag));
            }
            Err(msg) => {
                out.extend_from_slice(&proto::msg_error_response("22023", "ERROR", &msg));
            }
        }
        out.extend_from_slice(&proto::msg_ready_for_query(self.tx_status));
        proto::write_raw(write, &out).await
    }

    /// Answer an extended-protocol batch whose executions are all
    /// gateway-virtual. State changes (SET esuyo.consistency) apply
    /// at Execute time, mirroring backend semantics.
    async fn answer_extended_virtual<W>(
        &mut self,
        write: &mut W,
        msgs: &[FrontendMsg],
    ) -> GwResult<()>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        let mut out: Vec<u8> = Vec::new();
        let mut failed = false;
        for msg in msgs {
            if failed && msg.tag != b'S' {
                continue; // extended protocol: skip to Sync after an error
            }
            match msg.tag {
                b'P' => out.extend_from_slice(&proto::msg_parse_complete()),
                b'B' => out.extend_from_slice(&proto::msg_bind_complete()),
                b'D' => {
                    if let Some((kind_byte, name)) = parse_describe(&msg.payload) {
                        let stmt_name = if kind_byte == b'P' {
                            self.portals
                                .get(&name)
                                .map(|p| p.statement.clone())
                                .unwrap_or_default()
                        } else {
                            name.clone()
                        };
                        let vq = self
                            .statements
                            .get(&stmt_name)
                            .and_then(|r| r.virtual_kind.clone());
                        if kind_byte == b'S' {
                            out.extend_from_slice(&proto::msg_parameter_description(0));
                        }
                        match vq {
                            Some(VirtualQuery::ConsistencySet(_))
                            | Some(VirtualQuery::ConsistencyReset) => {
                                out.extend_from_slice(&proto::msg_no_data());
                            }
                            Some(other) => {
                                let cols = virtual_columns(&other);
                                out.extend_from_slice(&proto::msg_row_description(&cols));
                            }
                            None => out.extend_from_slice(&proto::msg_no_data()),
                        }
                    }
                }
                b'E' => {
                    if let Some((portal, _)) = parse_execute(&msg.payload) {
                        let stmt_name = self
                            .portals
                            .get(&portal)
                            .map(|p| p.statement.clone())
                            .unwrap_or_default();
                        let vq = self
                            .statements
                            .get(&stmt_name)
                            .and_then(|r| r.virtual_kind.clone());
                        match vq {
                            Some(kind) => match self.virtual_result(&kind).await {
                                Ok(res) => {
                                    for row in &res.rows {
                                        out.extend_from_slice(&proto::msg_data_row(row));
                                    }
                                    out.extend_from_slice(&proto::msg_command_complete(&res.tag));
                                }
                                Err(e) => {
                                    out.extend_from_slice(&proto::msg_error_response(
                                        "22023", "ERROR", &e,
                                    ));
                                    failed = true;
                                }
                            },
                            None => {
                                out.extend_from_slice(&proto::msg_error_response(
                                    "42601",
                                    "ERROR",
                                    "gateway cannot execute this statement virtually",
                                ));
                                failed = true;
                            }
                        }
                        if let Some(p) = self.portals.get_mut(&portal) {
                            p.suspended = false;
                        }
                    }
                }
                b'C' => out.extend_from_slice(&proto::msg_close_complete()),
                b'S' => {
                    out.extend_from_slice(&proto::msg_ready_for_query(self.tx_status));
                }
                b'H' => {}
                _ => {
                    out.extend_from_slice(&proto::msg_error_response(
                        "08P01",
                        "ERROR",
                        "unexpected frontend message in virtual batch",
                    ));
                    failed = true;
                }
            }
        }
        proto::write_raw(write, &out).await
    }
}

fn virtual_columns(kind: &VirtualQuery) -> Vec<(String, u32)> {
    match kind {
        VirtualQuery::ConsistencyShow => vec![("esuyo.consistency".to_string(), 25)],
        VirtualQuery::GatewayShow | VirtualQuery::GatewayStatus => {
            vec![("esuyo_gateway".to_string(), 25)]
        }
        VirtualQuery::GatewayNodes => vec![
            ("node".to_string(), 25),
            ("role".to_string(), 25),
            ("healthy".to_string(), 16),
            ("applied_seq".to_string(), 20),
            ("lag_records".to_string(), 20),
            ("reads".to_string(), 20),
            ("writes".to_string(), 20),
        ],
        _ => Vec::new(),
    }
}

// ---------------------------------------------------------------------
// Backend execution (one attempt on one node)
// ---------------------------------------------------------------------

/// Total budget (Phase 7f Bug #23) for re-discovering a leader
/// within one batch: on-demand polls with backoff, shared across
/// retries of the same batch. Bounds how long a write waits out an
/// election instead of failing fast with `57P03`.
const LEADER_RETRY_BUDGET: Duration = Duration::from_secs(3);

enum AttemptOutcome {
    Success,
    /// Transport failed. `forwarded` = anything already sent to the
    /// client (the read-retry criterion: nothing seen, safe to
    /// re-route). `sent` = the client batch's bytes were handed to
    /// a backend (conservatively true from the first write attempt,
    /// even a failed one, since a partial kernel delivery can still
    /// be executed by the backend). The write-retry criterion is
    /// `!sent` — `!forwarded` alone is NOT safe: a leader can apply
    /// the batch and die before its reply is relayed (found by
    /// raft_chaos phase 2: the retry duplicated an applied batch).
    TransportFailed {
        forwarded: bool,
        sent: bool,
    },
    /// Backend refused the batch with SQLSTATE 25006 (read-only /
    /// not-leader): definitively not applied on that node, and
    /// nothing was forwarded to the client — safe to retry on the
    /// rediscovered leader (Phase 7f Bug #23).
    RefusedNotLeader,
    /// Replaying a recorded statement onto this backend was
    /// rejected with a SQL error from the replayed Parse. The
    /// backend is alive and the
    /// client batch was never sent, so nothing was forwarded and
    /// nothing was applied: safe to retry on the leader, where the
    /// replay is most likely to succeed. `code`/`message` are the
    /// backend's SQLSTATE/message, surfaced verbatim if no retry
    /// target remains.
    ReplayFailed {
        code: String,
        message: String,
    },
    ClientGone,
}

impl Session {
    /// #654 round 2: forget a duplicate's original definition
    /// (proved not live: its replay was rejected, or backend
    /// Describe prepares it with an error) and register this
    /// batch's definition under the name instead, mirroring
    /// `plan_batch`'s insert for a fresh Parse. The name is added
    /// to `dead` so the scrub closes the physical remnant and the
    /// occurrence is upgraded for rollback bookkeeping.
    fn reclassify_dead_dup(
        &mut self,
        name: &str,
        msgs: &[FrontendMsg],
        plan: &mut BatchPlan,
        dead: &mut HashSet<String>,
    ) {
        dead.insert(name.to_string());
        let mut occ_idx: Option<usize> = None;
        let mut found: Option<FrontendMsg> = None;
        let mut idx = 0usize;
        for m in msgs {
            if m.tag == b'P' {
                if let Some((n, _)) = parse_parse(&m.payload) {
                    if n == name && occ_idx.is_none() {
                        occ_idx = Some(idx);
                        found = Some(m.clone());
                    }
                }
                idx += 1;
            }
        }
        let (Some(fd), Some(oi)) = (found, occ_idx) else {
            return;
        };
        self.statements.remove(name);
        if let Some((pname, query)) = parse_parse(&fd.payload) {
            let class = classify_one(&query);
            let hint = extract_hint(&query);
            let virtual_kind = detect_virtual(&query);
            if virtual_kind.is_none()
                && (matches!(class, Class::Session)
                    || (query.len() < 512 && query.to_ascii_lowercase().contains("set_config")))
            {
                self.record_session_set(&query);
            }
            let invalidation = stmt_invalidation(&query);
            let qhash = hash_str(&query);
            self.statements.insert(
                pname.clone(),
                RecordedStmt {
                    frame: fd.raw.clone(),
                    hash: qhash,
                    class,
                    hint,
                    virtual_kind,
                    sql: query,
                },
            );
            if let Some(eff) = invalidation {
                self.apply_stmt_invalidation(&eff);
            }
            if oi < plan.parse_occurrences.len() {
                plan.parse_occurrences[oi] = Some((pname, qhash));
            }
        }
    }

    /// Ensure every statement this batch references without parsing
    /// it (Bind targets and Describe-statement targets) exists on
    /// `conn` with the recorded definition. Stale definitions force
    /// a reconnect (fresh statement store). Parses carried by the
    /// batch itself are *not* recorded here: their hashes are
    /// committed only after the batch completes without an error
    /// (see `attempt_on_node_inner`), because a Parse the backend
    /// rejects must not leave a hash claiming the statement exists.
    /// Describe-portal is covered by portal pinning in `plan_batch`
    /// (the portal itself, not just its statement, lives on one
    /// node).
    async fn ensure_batch_statements(
        &mut self,
        node: usize,
        conn: &mut BackendConn,
        msgs: &[FrontendMsg],
        plan: &BatchPlan,
    ) -> Result<(), StatementStateError> {
        let mut parsed_here: HashSet<String> = HashSet::new();
        for m in msgs {
            if m.tag == b'P' {
                if let Some((name, _)) = parse_parse(&m.payload) {
                    parsed_here.insert(name);
                }
            }
        }
        let mut binds: Vec<String> = Vec::new();
        for m in msgs {
            if m.tag == b'B' {
                if let Some((_, stmt)) = parse_bind(&m.payload) {
                    if !parsed_here.contains(&stmt) && !binds.contains(&stmt) {
                        binds.push(stmt);
                    }
                }
            } else if m.tag == b'D' {
                // Describe-statement in its own batch lands on any
                // node (reads are spread); replay onto it like Bind
                // instead of letting the backend answer E26000 for
                // a statement the client successfully prepared.
                if let Some((b'S', stmt)) = parse_describe(&m.payload) {
                    if !parsed_here.contains(&stmt) && !binds.contains(&stmt) {
                        binds.push(stmt);
                    }
                }
            }
        }
        // #654: a duplicate named Parse whose original predates this
        // batch needs the ORIGINAL definition physically present on
        // this backend, or a backend that never saw the first Parse
        // would accept the duplicate instead of answering 42P05.
        // (Duplicates of a Parse earlier in the same batch need no
        // replay: the forwarded first Parse creates it there.)
        for stmt in &plan.preexisting_dup_parses {
            if !binds.contains(stmt) {
                binds.push(stmt.clone());
            }
        }
        for stmt in binds {
            let Some(rec) = self.statements.get(&stmt).cloned() else {
                continue; // unknown here: backend will error, as direct
            };
            if rec.virtual_kind.is_some() && !plan.preexisting_dup_parses.contains(&stmt) {
                continue; // virtual batches never reach a backend
            }
            let known = self
                .backend_stmt_hashes
                .get(&node)
                .and_then(|m| m.get(&stmt))
                .copied();
            if known.is_some() && known != Some(rec.hash) {
                return Err(StatementStateError::Stale);
            }
            if known.is_none() {
                conn.ensure_statement(&rec.frame)
                    .await
                    .map_err(|e| match e {
                        ReplayError::Rejected { code, message } => {
                            // #654 round 2: a rejected replay of a
                            // duplicate's original definition proves
                            // the original never landed (syntax
                            // error or aborted transaction) — signal
                            // DeadDup so the attempt resyncs the
                            // connection and reclassifies the name
                            // instead of failing the batch.
                            if plan.preexisting_dup_parses.contains(&stmt) {
                                StatementStateError::DeadDup {
                                    name: stmt.clone(),
                                    code,
                                }
                            } else {
                                StatementStateError::Rejected { code, message }
                            }
                        }
                        ReplayError::Transport => StatementStateError::Transport,
                    })?;
                // Only now — the backend answered ParseComplete —
                // may the hash be recorded for this node.
                self.backend_stmt_hashes
                    .entry(node)
                    .or_default()
                    .insert(stmt, rec.hash);
            }
        }
        Ok(())
    }

    /// Metrics wrapper around [`Self::attempt_on_node_inner`]:
    /// records one statement attempt (kind from the batch's first
    /// simple-Query/Parse SQL, error if the backend sent an
    /// `ErrorResponse` or the attempt transport-failed/was refused
    /// as not-leader). Retried batches count once per attempt;
    /// client-gone attempts are not recorded. Rows ingested are not
    /// knowable at the gateway (backend `CommandComplete` tags are
    /// relayed undecoded) and stay 0 here.
    async fn attempt_on_node<R, W>(
        &mut self,
        node: usize,
        msgs: &[FrontendMsg],
        plan: &BatchPlan,
        read: &mut R,
        write: &mut W,
        suppress_not_leader: bool,
    ) -> AttemptOutcome
    where
        R: tokio::io::AsyncBufRead + Unpin,
        W: tokio::io::AsyncWrite + Unpin,
    {
        let kind = crate::ops::StatementKind::from_sql(
            &batch_sql_text(msgs, &self.statements).unwrap_or_default(),
        );
        let started = std::time::Instant::now();
        self.attempt_saw_error = false;
        let outcome = self
            .attempt_on_node_inner(node, msgs, plan, read, write, suppress_not_leader)
            .await;
        if !matches!(outcome, AttemptOutcome::ClientGone) {
            let is_error = self.attempt_saw_error
                || matches!(
                    outcome,
                    AttemptOutcome::TransportFailed { .. }
                        | AttemptOutcome::RefusedNotLeader
                        | AttemptOutcome::ReplayFailed { .. }
                );
            self.cluster
                .metrics_registry()
                .record_statement(kind, is_error, started.elapsed(), 0);
        }
        outcome
    }

    async fn attempt_on_node_inner<R, W>(
        &mut self,
        node: usize,
        msgs: &[FrontendMsg],
        plan: &BatchPlan,
        read: &mut R,
        write: &mut W,
        suppress_not_leader: bool,
    ) -> AttemptOutcome
    where
        R: tokio::io::AsyncBufRead + Unpin,
        W: tokio::io::AsyncWrite + Unpin,
    {
        // Per-attempt plan clone (#654 round 2): the liveness probe
        // below may reclassify a duplicate occurrence on this
        // attempt (original proved dead); a retry of the same client
        // batch on another node must re-probe from the original
        // plan, not inherit this attempt's reclassification.
        let mut plan_owned = plan.clone();
        let plan = &mut plan_owned;
        let spec = match self.cluster.node_spec(node) {
            Some(s) => s,
            None => {
                return AttemptOutcome::TransportFailed {
                    forwarded: false,
                    sent: false,
                }
            }
        };
        let mut conn = match self.get_backend(node).await {
            Ok(c) => c,
            Err(_) => {
                self.cluster.mark_unhealthy(node).await;
                return AttemptOutcome::TransportFailed {
                    forwarded: false,
                    sent: false,
                };
            }
        };
        let mut dead_dup_names: HashSet<String> = HashSet::new();
        'ensure_stage: loop {
            match self
                .ensure_batch_statements(node, &mut conn, msgs, plan)
                .await
            {
                Ok(()) => break 'ensure_stage,
                Err(StatementStateError::DeadDup { name, code }) => {
                    // The replayed original of a duplicate was
                    // rejected (never landed): resync the same
                    // backend session, forget the original,
                    // register this batch's definition, and retry
                    // the ensure stage without that name.
                    if conn.sync_drain().await.is_err() {
                        self.cluster.mark_unhealthy(node).await;
                        self.discard_backend(node, conn).await;
                        self.backend_stmt_hashes.remove(&node);
                        return AttemptOutcome::TransportFailed {
                            forwarded: false,
                            sent: false,
                        };
                    }
                    if code == "25P02" {
                        // #654 round 3: the replay was rejected by
                        // the aborted-transaction state, not because
                        // the original is dead — it may be genuinely
                        // live (PostgreSQL answers the forwarded
                        // batch 25P02 and keeps it). Never
                        // reclassify on 25P02: drop only this
                        // attempt's ensure obligation for the name
                        // and retry the ensure stage; the probe
                        // below likewise keeps 25P02 duplicates.
                        plan.preexisting_dup_parses.remove(&name);
                        continue 'ensure_stage;
                    }
                    self.reclassify_dead_dup(&name, msgs, plan, &mut dead_dup_names);
                    plan.preexisting_dup_parses.remove(&name);
                    continue 'ensure_stage;
                }
                Err(StatementStateError::Stale) => {
                    // This backend holds a different definition
                    // under a reused name: reconnect with a clean
                    // statement store and replay again.
                    self.discard_backend(node, conn).await;
                    self.backend_stmt_hashes.remove(&node);
                    match self.get_backend(node).await {
                        Ok(fresh) => {
                            conn = fresh;
                            continue 'ensure_stage;
                        }
                        Err(_) => {
                            self.cluster.mark_unhealthy(node).await;
                            return AttemptOutcome::TransportFailed {
                                forwarded: false,
                                sent: false,
                            };
                        }
                    }
                }
                Err(StatementStateError::Transport) => {
                    self.cluster.mark_unhealthy(node).await;
                    self.discard_backend(node, conn).await;
                    self.backend_stmt_hashes.remove(&node);
                    return AttemptOutcome::TransportFailed {
                        forwarded: false,
                        sent: false,
                    };
                }
                Err(StatementStateError::Rejected { code, message }) => {
                    // The replayed Parse itself was rejected with a
                    // SQL error. The backend is alive but left in
                    // extended-protocol error-skip state; discard
                    // the connection (which also forgets its
                    // statement hashes) without marking the node
                    // unhealthy, and let the caller retry the
                    // never-sent batch on the leader.
                    self.discard_backend(node, conn).await;
                    return AttemptOutcome::ReplayFailed { code, message };
                }
            }
        }
        // #654 round 2 (blocker B1): a registry entry is only a
        // duplicate for 42P05 purposes when the original statement
        // is really live. Backends store a Parse lazily (syntax
        // only), so a name whose definition never validated
        // (`SELECT badcol`, a failed Bind/Execute, ...) sits in the
        // registry and on the backend without being a live
        // PostgreSQL prepared statement: PostgreSQL rejected that
        // first Parse (`42703`/`42P01` at Parse time) and accepts a
        // corrected re-Parse of the same name with no Close. Probe
        // each pre-existing duplicate with an internal Describe on
        // this backend (which prepares the stored definition): on
        // an error other than 25P02 (aborted transaction, where the
        // forwarded batch itself answers 25P02 and the original
        // may be genuinely live) the original is dead — forget it,
        // register the new definition, and scrub the name below so
        // the forwarded Parse recreates it. A runtime execution
        // failure of a valid definition probes Live (Describe
        // prepares fine) and keeps the 42P05 treatment, as in
        // PostgreSQL.
        let mut probe_failed = false;
        let preexisting_dups: Vec<String> = plan.preexisting_dup_parses.iter().cloned().collect();
        for name in &preexisting_dups {
            match conn.probe_statement_live(name).await {
                Ok(StatementProbe::Live) => {}
                Ok(StatementProbe::Dead(code)) => {
                    if code == "25P02" {
                        continue;
                    }
                    self.reclassify_dead_dup(name, msgs, plan, &mut dead_dup_names);
                }
                Err(_) => {
                    probe_failed = true;
                    break;
                }
            }
        }
        if probe_failed {
            self.cluster.mark_unhealthy(node).await;
            self.discard_backend(node, conn).await;
            self.backend_stmt_hashes.remove(&node);
            return AttemptOutcome::TransportFailed {
                forwarded: false,
                sent: false,
            };
        }
        // #634 follow-up: scrub same-named statements before a
        // forwarded named Parse reaches this backend. Backends
        // answer PostgreSQL's 42P05 when the name already exists
        // physically (replay churn, or a DEALLOCATE/DISCARD that
        // was routed to a different backend than this one); the
        // gateway's logical session is the authority, so an
        // internal Close makes the forwarded Parse recreate the
        // statement instead of failing it. Unnamed Parses replace
        // freely and are never scrubbed.
        //
        // #654 exception: a client-originated duplicate named Parse
        // (already in the logical registry at plan time) is NOT
        // scrubbed: the logical session, not the physical backend,
        // decides, and PostgreSQL rejects the duplicate with
        // 42P05 leaving the original definition in place. The
        // internal replay scrub in `BackendConn::ensure_statement`
        // is unchanged, so Bind-replay/DEALLOCATE healing on
        // another backend still overwrites freely.
        let mut scrub_failed = false;
        for m in msgs.iter() {
            if m.tag == b'P' {
                if let Some((name, _)) = parse_parse(&m.payload) {
                    if !name.is_empty()
                        && (!plan.dup_named_parses.contains(&name)
                            || dead_dup_names.contains(&name))
                        && conn.close_statement(&name).await.is_err()
                    {
                        scrub_failed = true;
                        break;
                    }
                }
            }
        }
        if scrub_failed {
            self.cluster.mark_unhealthy(node).await;
            self.discard_backend(node, conn).await;
            self.backend_stmt_hashes.remove(&node);
            return AttemptOutcome::TransportFailed {
                forwarded: false,
                sent: false,
            };
        }
        // Session-state sync (Phase 7e): this backend connection may
        // predate SETs recorded since it was established. Apply the
        // missing tail, in order, before the client batch runs here —
        // for every batch, whatever backend serves it.
        if self.sync_session_sets(node, &mut conn).await.is_err() {
            self.cluster.mark_unhealthy(node).await;
            self.discard_backend(node, conn).await;
            self.backend_stmt_hashes.remove(&node);
            return AttemptOutcome::TransportFailed {
                forwarded: false,
                sent: false,
            };
        }
        // Cancel forwarding target for the duration of the batch.
        {
            let mut reg = self.registry.lock().await;
            reg.insert(
                self.pid,
                (
                    self.secret,
                    Some(CancelTarget {
                        pg_addr: spec.pg_addr,
                        backend_pid: conn.backend_pid,
                        backend_secret: conn.backend_secret,
                    }),
                ),
            );
        }
        self.cluster.in_flight_inc(node);
        if plan.decision == RouteDecision::ReadRoute && plan.executes {
            self.cluster.note_read_routed(node);
        } else if plan.decision == RouteDecision::LeaderBound && (plan.executes || plan.has_parse) {
            self.cluster.note_write_routed(node);
        }

        let mut raw: Vec<u8> = Vec::new();
        for m in msgs {
            raw.extend_from_slice(&m.raw);
        }
        // A live SUBSCRIBE COPY must not be buffered until CopyDone:
        // flush each CopyData frame so the feed reaches the client with
        // live latency (PUBSUB design §10). The Execute batch is
        // Bind+Execute (no SQL text), so resolve the bound statement's
        // recorded SQL — a false positive only costs extra flushes.
        let live_copy = batch_sql_text(msgs, &self.statements)
            .unwrap_or_default()
            .to_ascii_lowercase()
            .contains("subscribe");
        let mut forwarded = false;
        // ParseCompletes relayed for this batch (#654 round 2):
        // occurrences at/after this count never landed on the
        // backend and are rolled back below on error.
        let mut parse_completes_seen = 0usize;
        // Position (among the batch's P/B/D/E/C messages) of the
        // message whose processing produced the first ErrorResponse,
        // counted in terminal responses seen before it (#654 round
        // 3): Parses after it were skipped in backend error-skip
        // state and never landed, so their plan-time registrations
        // are rolled back below.
        let mut first_error_pos: Option<usize> = None;
        let mut saw_not_leader = false;
        let mut outcome = AttemptOutcome::Success;
        if conn.write_raw(&raw).await.is_err() {
            // Batch bytes may be partially in the kernel/backend:
            // outcome unknown — never auto-retry a write from here.
            outcome = AttemptOutcome::TransportFailed {
                forwarded,
                sent: true,
            };
        } else {
            // Buffer relayed frames and flush in chunks (64 KiB, at
            // portal suspension, and at ReadyForQuery): flushing per
            // DataRow made streamed fetches ~20x slower than direct
            // (one flush syscall + tiny packet per row).
            let mut out: Vec<u8> = Vec::new();
            // COPY-in: set when the backend sends CopyInResponse
            // ('G'); from then on the client pump forwards CopyData/
            // CopyDone/Sync concurrently (see BackendConn).
            let mut copy_phase = false;
            // A live `COPY … SUBSCRIBE TO STDOUT` answers Execute with
            // CopyOutResponse ('H') but no CommandComplete until the feed
            // ends (possibly never). Parse/Bind/Describe terminals must
            // not make the relay stop forwarding live CopyData frames.
            let mut copy_out_live = false;
            let extended = !msgs.iter().any(|m| m.tag == b'Q');
            let mut pump = CopyPump::new(extended);
            // Flush-terminated batches (no Sync, not a simple Query)
            // get no ReadyForQuery: the relay ends when every
            // message's terminal response arrived (or at the first
            // ErrorResponse, after which the backend waits for the
            // client's Sync). Sync-terminated batches keep the
            // classic end-at-ReadyForQuery relay.
            let sync_terminated = batch_sync_terminated(msgs);
            let expected = expected_terminals(msgs);
            let mut terminals = 0usize;
            loop {
                if expected == 0 && !sync_terminated {
                    break; // bare Flush: the backend answers nothing
                }
                let next = if copy_phase {
                    match conn
                        .read_message_pumping_client(read, self.cfg.max_frame_bytes, &mut pump)
                        .await
                    {
                        Ok(frame) => Ok(Some(frame)),
                        Err(PumpError::ClientGone) => {
                            outcome = AttemptOutcome::ClientGone;
                            break;
                        }
                        Err(PumpError::TransportFailed) => {
                            outcome = AttemptOutcome::TransportFailed {
                                forwarded,
                                sent: true,
                            };
                            break;
                        }
                    }
                } else {
                    conn.read_message().await
                };
                match next {
                    Ok(Some((tag, payload))) => {
                        match tag {
                            b'S' => {
                                if let Some((k, v)) = parse_parameter_status(&payload) {
                                    conn.params.insert(k.clone(), v.clone());
                                    if k == "esuyo_last_write_seq" {
                                        if let Ok(seq) = v.parse::<u64>() {
                                            self.last_write_seq = seq;
                                        }
                                        proto::append_frame(&mut out, b'S', &payload);
                                    }
                                }
                                continue;
                            }
                            b'E' => {
                                if first_error_pos.is_none() {
                                    first_error_pos = Some(terminals);
                                }
                                self.attempt_saw_error = true;
                                // Phase 7f Bug #23: a 25006 (read-only
                                // replica / not leader) means this
                                // backend definitively did not apply
                                // the batch. Remember it so the reply
                                // can be suppressed at 'Z' and the
                                // batch retried on the real leader.
                                if suppress_not_leader
                                    && proto::parse_error_sqlstate(&payload).as_deref()
                                        == Some("25006")
                                {
                                    saw_not_leader = true;
                                }
                            }
                            b'1' => {
                                parse_completes_seen += 1;
                            }
                            b'Z' => {
                                if !payload.is_empty() {
                                    self.tx_status = payload[0];
                                }
                                proto::append_frame(&mut out, b'Z', &payload);
                                if suppress_not_leader && saw_not_leader && !forwarded {
                                    outcome = AttemptOutcome::RefusedNotLeader;
                                } else if proto::write_raw(write, &out).await.is_err() {
                                    outcome = AttemptOutcome::ClientGone;
                                }
                                break;
                            }
                            b's' => {
                                if let Some(portal) = &plan.execute_portal {
                                    if let Some(p) = self.portals.get_mut(portal) {
                                        p.suspended = true;
                                        p.node = Some(node);
                                    }
                                }
                            }
                            b'C' => {
                                if let Some(portal) = &plan.execute_portal {
                                    if let Some(p) = self.portals.get_mut(portal) {
                                        p.suspended = false;
                                    }
                                }
                            }
                            b'H' if live_copy => {
                                // CopyOutResponse for a live SUBSCRIBE feed:
                                // the backend follows with an unbounded
                                // stream of CopyData frames and no
                                // CommandComplete/ReadyForQuery until the
                                // feed ends. Keep relaying instead of
                                // stopping at the Parse/Bind terminals
                                // (PUBSUB design §10).
                                copy_out_live = true;
                            }
                            _ => {}
                        }
                        proto::append_frame(&mut out, tag, &payload);
                        if tag == b'G' {
                            // CopyInResponse: flush everything buffered
                            // (incl. BindComplete) so the client starts
                            // streaming CopyData, then pump.
                            copy_phase = true;
                            // A multi-statement query may COPY again.
                            pump = CopyPump::new(extended);
                        }
                        // Flush at CommandComplete during copy-in too:
                        // extended-protocol clients may wait for it
                        // before sending Sync (no ReadyForQuery yet).
                        if tag == b's'
                            || tag == b'G'
                            // `H` is CopyOutResponse (G is CopyInResponse).
                            // Flush it like the copy-in response: a live
                            // `COPY … SUBSCRIBE TO STDOUT` never sends
                            // ReadyForQuery, so buffering H would hang the
                            // client in `copy_out` until 64 KiB accumulated
                            // (PUBSUB design §10 live relay).
                            || tag == b'H'
                            || (copy_phase && tag == b'C')
                            || (live_copy && tag == b'd')
                            || out.len() >= 64 * 1024
                        {
                            if proto::write_raw(write, &out).await.is_err() {
                                outcome = AttemptOutcome::ClientGone;
                                break;
                            }
                            out.clear();
                            forwarded = true;
                        }
                        if is_terminal_tag(tag) {
                            terminals += 1;
                        }
                        // ReadyForQuery is still coming when the
                        // batch was Sync-terminated, or when the
                        // COPY pump already forwarded the client's
                        // Sync to the backend.
                        let z_expected = sync_terminated || (copy_phase && pump.client_done());
                        if !copy_out_live && !z_expected && expected > 0 && terminals >= expected {
                            if proto::write_raw(write, &out).await.is_err() {
                                outcome = AttemptOutcome::ClientGone;
                            }
                            break;
                        }
                        if tag == b'E' && !z_expected {
                            // The backend discards everything until
                            // the client's Sync: nothing more is
                            // coming for this batch. A not-yet-
                            // forwarded 25006 keeps the retry-on-
                            // leader semantics of the Z path.
                            if suppress_not_leader && saw_not_leader && !forwarded {
                                outcome = AttemptOutcome::RefusedNotLeader;
                            } else if proto::write_raw(write, &out).await.is_err() {
                                outcome = AttemptOutcome::ClientGone;
                            }
                            break;
                        }
                    }
                    Ok(None) | Err(_) => {
                        outcome = AttemptOutcome::TransportFailed {
                            forwarded,
                            sent: true,
                        };
                        break;
                    }
                }
            }
        }

        {
            let mut reg = self.registry.lock().await;
            reg.insert(self.pid, (self.secret, None));
        }
        self.cluster.in_flight_dec(node);

        match outcome {
            AttemptOutcome::Success => {
                // Commit this batch's Parses to the per-backend
                // hash map — only now that the backend completed
                // the batch without an ErrorResponse. (Previously
                // recorded before sending: a rejected Parse left a
                // hash claiming the statement existed here, and a
                // later Bind-only batch skipped the replay and hit
                // E26000.) On any error nothing is committed; a
                // later Bind replays the recorded definition.
                if self.attempt_saw_error {
                    // #654 round 2: roll back only names this
                    // attempt reclassified as dead duplicates
                    // (probe/DeadDup above) whose upgraded Parse
                    // never got a ParseComplete (e.g. rejected
                    // 25P02 inside an aborted transaction): the
                    // new definition is not live either, so the
                    // name must be free again. Names inserted at
                    // plan time stay registered even when their
                    // Parse failed, so a later Bind still replays
                    // the recorded definition and surfaces the
                    // real parse error (existing behaviour).
                    for occ in plan
                        .parse_occurrences
                        .iter()
                        .skip(parse_completes_seen)
                        .flatten()
                    {
                        let (name, hash) = occ;
                        if dead_dup_names.contains(name)
                            && self.statements.get(name).is_some_and(|r| r.hash == *hash)
                        {
                            self.statements.remove(name);
                        }
                    }
                    // #654 round 3: also roll back plan-time
                    // registrations for Parses positioned AFTER the
                    // batch's first error: the backend discarded
                    // them in error-skip state, so they never landed
                    // (and were never confirmed live) — keeping them
                    // poisoned the name exactly as in B3. The Parse
                    // AT the error position was attempted, so it
                    // stays registered (Bind still replays it and
                    // surfaces the real error, per the round-2
                    // rule above); doubtful cases keep main's
                    // behaviour.
                    if let Some(err_pos) = first_error_pos {
                        let mut pbdec_pos = 0usize;
                        let mut parse_positions: Vec<Option<usize>> =
                            Vec::with_capacity(plan.parse_occurrences.len());
                        for m in msgs {
                            match m.tag {
                                b'P' => {
                                    parse_positions.push(Some(pbdec_pos));
                                    pbdec_pos += 1;
                                }
                                b'B' | b'D' | b'E' | b'C' => {
                                    pbdec_pos += 1;
                                }
                                _ => {}
                            }
                        }
                        for (occ, pos) in plan.parse_occurrences.iter().zip(parse_positions.iter())
                        {
                            let (Some((name, hash)), Some(pos)) = (occ, pos) else {
                                continue;
                            };
                            if *pos > err_pos
                                && self.statements.get(name).is_some_and(|r| r.hash == *hash)
                            {
                                self.statements.remove(name);
                            }
                        }
                    }
                } else {
                    for m in msgs {
                        if m.tag == b'P' {
                            if let Some((name, query)) = parse_parse(&m.payload) {
                                self.backend_stmt_hashes
                                    .entry(node)
                                    .or_default()
                                    .insert(name, hash_str(&query));
                            }
                        }
                    }
                }
                // Pessimistically forget statements this batch may
                // have removed on this backend (Close / DEALLOCATE /
                // DISCARD ALL): applied after the commits above so
                // a same-batch Close wins, and safe in every case
                // (a missing hash only costs a replay).
                let (invalidated, invalidated_all) = batch_stmt_invalidations(msgs);
                if invalidated_all {
                    if let Some(map) = self.backend_stmt_hashes.get_mut(&node) {
                        map.clear();
                    }
                } else if !invalidated.is_empty() {
                    if let Some(map) = self.backend_stmt_hashes.get_mut(&node) {
                        for name in &invalidated {
                            map.remove(name);
                        }
                    }
                }
                // The batch's own session SETs (recorded at plan time
                // and synced above) are applied on this backend.
                let total = self.session_sets.len();
                self.backend_sets_applied.insert(node, total);
                // Bindings made by this batch live on this node
                // (a re-Bind of the same portal replaces it there).
                // Only trust this when the batch had no error: a
                // failed Bind may not have created the portal here.
                if !self.attempt_saw_error {
                    for m in msgs {
                        if m.tag == b'B' {
                            if let Some((portal, _)) = parse_bind(&m.payload) {
                                if let Some(p) = self.portals.get_mut(&portal) {
                                    p.node = Some(node);
                                }
                            }
                        }
                    }
                }
                self.put_backend(node, conn);
            }
            AttemptOutcome::ClientGone => {
                self.discard_backend(node, conn).await;
                self.backend_stmt_hashes.remove(&node);
            }
            AttemptOutcome::TransportFailed { .. } => {
                self.cluster.mark_unhealthy(node).await;
                self.discard_backend(node, conn).await;
                self.backend_stmt_hashes.remove(&node);
            }
            AttemptOutcome::RefusedNotLeader => {
                // Backend alive but not leader: keep the connection
                // (valid for reads), drop its stale leader claim
                // until the next poll refreshes roles. No Parse
                // hashes are committed (the batch errored), but
                // statements it may have removed before the refusal
                // are forgotten pessimistically, as on Success.
                let (invalidated, invalidated_all) = batch_stmt_invalidations(msgs);
                if invalidated_all {
                    if let Some(map) = self.backend_stmt_hashes.get_mut(&node) {
                        map.clear();
                    }
                } else if !invalidated.is_empty() {
                    if let Some(map) = self.backend_stmt_hashes.get_mut(&node) {
                        for name in &invalidated {
                            map.remove(name);
                        }
                    }
                }
                self.cluster.mark_unhealthy(node).await;
                self.put_backend(node, conn);
            }
            AttemptOutcome::ReplayFailed { .. } => {
                // Produced only by the pre-send ensure stage (which
                // returns early with the connection already
                // discarded); kept for exhaustiveness.
                self.discard_backend(node, conn).await;
            }
        }
        outcome
    }

    /// Pick a node for a read-routed batch under `consistency`,
    /// verifying read-your-writes / seq requirements (.fallback to
    /// the leader is counted via the routed-reads counters + log).
    async fn choose_read_node(
        &mut self,
        consistency: Consistency,
        infos: &[NodeInfo],
        leader: Option<usize>,
    ) -> Option<usize> {
        let eligible = self.cluster.eligible_replicas(infos);
        match consistency {
            Consistency::Leader => leader,
            Consistency::Eventual => self.pick(&eligible).or(leader),
            Consistency::ReadYourWrites | Consistency::Seq(_) => {
                let need = consistency.required_seq(self.last_write_seq);
                if need == 0 {
                    return self.pick(&eligible).or(leader);
                }
                let pick = self.pick(&eligible);
                match pick {
                    Some(idx) => {
                        let leader_last = leader
                            .and_then(|l| infos.iter().find(|i| i.idx == l))
                            .map(|i| i.last_seq)
                            .unwrap_or(0);
                        if leader_last < need {
                            // The leader itself has not reached seq
                            // (cannot happen for committed writes, but
                            // polls can be stale): serving anywhere
                            // would violate the guarantee; leader is
                            // still the best available answer.
                            self.log("ryw: leader behind required seq; using leader anyway");
                            return leader.or(Some(idx));
                        }
                        if self.verify_seq(idx, need, infos).await {
                            Some(idx)
                        } else {
                            self.log(&format!(
                                "ryw: replica node {idx} did not reach seq {need}; falling back to leader"
                            ));
                            leader
                        }
                    }
                    None => leader,
                }
            }
        }
    }

    async fn respond_error<W>(
        &self,
        write: &mut W,
        sqlstate: &str,
        severity: &str,
        message: &str,
    ) -> GwResult<()>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        let mut out = proto::msg_error_response(sqlstate, severity, message);
        out.extend_from_slice(&proto::msg_ready_for_query(self.tx_status));
        proto::write_raw(write, &out).await
    }

    async fn run<R, W>(&mut self, read: &mut R, write: &mut W) -> GwResult<()>
    where
        R: tokio::io::AsyncBufRead + Unpin,
        W: tokio::io::AsyncWrite + Unpin,
    {
        loop {
            let msgs = match read_batch(read, self.cfg.max_frame_bytes, self.cfg.idle_timeout_secs)
                .await
            {
                Ok(Some(m)) => m,
                Ok(None) => return Ok(()),
                Err(e) => {
                    self.log(&format!("batch read failed: {e}"));
                    return Ok(());
                }
            };
            if msgs.iter().any(|m| m.tag == b'X') {
                return Ok(());
            }
            self.execute_batch(read, &msgs, write).await;
        }
    }

    async fn execute_batch<R, W>(&mut self, read: &mut R, msgs: &[FrontendMsg], write: &mut W)
    where
        R: tokio::io::AsyncBufRead + Unpin,
        W: tokio::io::AsyncWrite + Unpin,
    {
        let plan = self.plan_batch(msgs);
        if let Some(target) = &plan.identity_violation {
            let _ = self
                .respond_error(
                    write,
                    "42501",
                    "ERROR",
                    &format!(
                        "permission denied to set session authorization \"{target}\" \
                         (the gateway owns client identity)"
                    ),
                )
                .await;
            return;
        }
        if plan.write_violation {
            let who = self
                .auth_user
                .clone()
                .unwrap_or_else(|| self.cfg.user.clone());
            let _ = self
                .respond_error(
                    write,
                    "42501",
                    "ERROR",
                    &format!("permission denied: role \"{who}\" is read-only at the gateway"),
                )
                .await;
            return;
        }
        let sync_only = batch_sync_only(msgs);
        let sync_terminated = batch_sync_terminated(msgs);
        let unlisten_batch = batch_has_unlisten(msgs);
        // A lost LISTEN subscription makes the connection unusable
        // until the client acknowledges it with UNLISTEN (review
        // round 2): every other statement fails with 08006 instead of
        // silently running with the listener gone.
        if self.listen_lost {
            if unlisten_batch {
                self.listen_lost = false;
                self.listen_pin = None;
            } else {
                self.log("LISTEN pin lost; refusing batch until UNLISTEN");
                let _ = self
                    .respond_error(
                        write,
                        "08006",
                        "ERROR",
                        "LISTEN subscription lost (pinned backend failed or \
                         lost leadership); issue UNLISTEN to recover",
                    )
                    .await;
                return;
            }
        }

        // --- gateway-virtual batches ---
        // (#654: a duplicate named Parse involving a virtual
        // statement goes to a backend below so it answers 42P05.)
        if plan.virtual_batch && !plan.dup_virtual_parse {
            let is_simple = msgs.iter().any(|m| m.tag == b'Q');
            if is_simple {
                if let Some(m) = msgs.iter().find(|m| m.tag == b'Q') {
                    let text = parse_query(&m.payload).unwrap_or_default();
                    if let Some(kind) = detect_virtual(&text) {
                        let _ = self.answer_simple_virtual(write, &kind).await;
                        return;
                    }
                }
            } else {
                let _ = self.answer_extended_virtual(write, msgs).await;
                if !sync_terminated {
                    // Answered at Flush: the client's Sync, when it
                    // comes, is answered here too (see below).
                    self.pending_sync_virtual = true;
                }
                return;
            }
        }

        // A Flush-terminated batch that errored left its backend in
        // error-skip state. A Sync-only batch closes that state on
        // the same node; any other batch first resyncs the node
        // with a synthesized Sync so its queued work is not lost.
        if sync_only && self.pending_sync_virtual {
            let _ = self.answer_extended_virtual(write, msgs).await;
            if msgs.iter().any(|m| m.tag == b'S') {
                self.pending_sync_virtual = false;
            }
            return;
        }
        if let Some(pnode) = self.awaiting_sync {
            if !sync_only {
                self.resync_node(pnode).await;
            }
        }

        let infos = self.cluster.snapshot().await;
        let leader = self.leader(&infos);
        // Review HIGH: invalidate a LISTEN pin whose node is
        // no longer a healthy leader/standalone node (e.g. an old
        // leader resumed as a Raft follower). Its backend session's
        // LISTEN registration can no longer receive the new leader's
        // notifications, so surface the loss instead of silently
        // pinning reads to the demoted node forever.
        if let Some(pin) = self.listen_pin {
            if listen_pin_is_stale(&infos, pin) {
                self.listen_pin = None;
                if unlisten_batch {
                    self.listen_lost = false;
                } else {
                    self.listen_lost = true;
                    self.log(&format!(
                        "LISTEN pin on node {pin} stale (role={:?} leader={:?}); \
                         returning 08006 until UNLISTEN",
                        infos.get(pin).and_then(|i| i.role.map(|r| r.as_str())),
                        leader
                    ));
                    let _ = self
                        .respond_error(
                            write,
                            "08006",
                            "ERROR",
                            "LISTEN subscription lost: pinned backend is no \
                             longer a healthy leader; issue UNLISTEN to recover",
                        )
                        .await;
                    return;
                }
            }
        }
        let consistency = self.effective_consistency(&plan);
        let pinned = self
            .tx_pin
            .or(plan.portal_pin)
            .or(self.listen_pin)
            .or(if sync_only { self.awaiting_sync } else { None });
        let retryable = plan.decision == RouteDecision::ReadRoute && pinned.is_none();
        // Phase 7f Bug #23: an unpinned leader-bound (write) batch is
        // retried across a leader change — on a transport failure
        // before anything was sent to a backend (!sent), or a
        // definitive 25006 refusal — by re-polling for the new leader
        // immediately and re-attempting within a bounded budget.
        // Pinned batches (inside a transaction / suspended portal)
        // never move.
        let leader_wait = plan.decision == RouteDecision::LeaderBound && pinned.is_none();
        let mut leader_deadline: Option<std::time::Instant> = None;

        // --- routing ---
        let mut node = if let Some(p) = pinned {
            Some(p)
        } else if plan.decision == RouteDecision::LeaderBound {
            leader
        } else {
            self.choose_read_node(consistency, &infos, leader).await
        };

        if node.is_none() && leader_wait {
            // No leader in the last poll (election in flight?):
            // discover on demand with backoff instead of failing
            // the batch outright.
            node = self.wait_for_leader(None, &mut leader_deadline).await;
        }

        let Some(mut node) = node else {
            let msg = if plan.decision == RouteDecision::LeaderBound {
                "no leader available"
            } else {
                "no eligible node available"
            };
            let _ = self.respond_error(write, "57P03", "ERROR", msg).await;
            return;
        };

        self.log(&format!(
            "route decision={:?} consistency={} pinned={:?} -> node {node} (leader {:?})",
            plan.decision,
            consistency.as_str(),
            pinned,
            leader
        ));

        let mut tried: HashSet<usize> = HashSet::new();
        let mut attempts = 0u32;
        loop {
            tried.insert(node);
            let outcome = self
                .attempt_on_node(node, msgs, &plan, read, write, leader_wait)
                .await;
            match outcome {
                AttemptOutcome::Success => {
                    if self.tx_status == b'I' {
                        self.tx_pin = None;
                    } else if self.tx_pin.is_none() {
                        self.tx_pin = Some(node);
                    }
                    // LISTEN pins this session to the backend that
                    // registered it; UNLISTEN * releases the pin.
                    match plan.listen_cmd {
                        Some(ListenCmd::Listen) => {
                            self.listen_pin = Some(node);
                            self.listen_lost = false;
                        }
                        Some(ListenCmd::UnlistenAll) => {
                            self.listen_pin = None;
                            self.listen_lost = false;
                        }
                        None => {}
                    }
                    // Track extended-protocol error-skip state for
                    // Flush-terminated batches: an errored one
                    // leaves its backend waiting for a Sync; a
                    // Sync-terminated batch (in particular the
                    // pinned Sync-only batch) clears it.
                    if sync_terminated {
                        if self.awaiting_sync == Some(node) {
                            self.awaiting_sync = None;
                        }
                    } else if self.attempt_saw_error {
                        self.awaiting_sync = Some(node);
                    }
                    return;
                }
                AttemptOutcome::ClientGone => return,
                AttemptOutcome::ReplayFailed { code, message } => {
                    // The recorded statement could not be replayed
                    // on this node (the backend rejected the
                    // replayed Parse with a SQL error). The batch
                    // was never sent anywhere, so retrying on the
                    // leader is safe for reads and writes alike; if
                    // the leader rejects the replay too (or the
                    // batch is pinned), surface the backend's own
                    // SQLSTATE instead of a misleading 08006.
                    attempts += 1;
                    self.log(&format!(
                        "statement replay rejected on node {node} ({code}): {message}"
                    ));
                    if pinned.is_none() {
                        let infos = self.cluster.snapshot().await;
                        if let Some(l) = self.leader(&infos) {
                            if !tried.contains(&l) {
                                node = l;
                                continue;
                            }
                        }
                    }
                    let _ = self.respond_error(write, &code, "ERROR", &message).await;
                    return;
                }
                AttemptOutcome::RefusedNotLeader => {
                    attempts += 1;
                    self.log(&format!(
                        "batch refused 25006 by node {node}; leader_wait={leader_wait}"
                    ));
                    if !sync_terminated && self.attempt_saw_error {
                        // That backend is in error-skip state now;
                        // resync it before any later batch reuses it.
                        self.awaiting_sync = Some(node);
                    }
                    if leader_wait {
                        if let Some(next) =
                            self.wait_for_leader(Some(node), &mut leader_deadline).await
                        {
                            node = next;
                            continue;
                        }
                    }
                    // A listen pin to a node that is no longer the
                    // leader is dead (its backend session holds the
                    // registration): drop it and mark the
                    // subscription lost so later batches error with
                    // 08006 until the client issues UNLISTEN. Inside
                    // a transaction the tx pin still dominates the
                    // route decision.
                    if self.listen_pin == Some(node) {
                        self.listen_pin = None;
                        self.listen_lost = true;
                    }
                    let _ = self
                        .respond_error(write, "57P03", "ERROR", "no leader available")
                        .await;
                    return;
                }
                AttemptOutcome::TransportFailed { forwarded, sent } => {
                    attempts += 1;
                    let can_retry = retryable && !forwarded && attempts == 1;
                    if can_retry {
                        if let Some(alt) = self.alternate_node(node, &tried).await {
                            node = alt;
                            continue;
                        }
                    }
                    self.log(&format!(
                        "batch transport-failed on node {node} forwarded={forwarded} sent={sent}; \
                         leader_wait={leader_wait}"
                    ));
                    // Write retry requires !sent (batch never reached
                    // a backend), NOT merely !forwarded (nothing
                    // reached the client): a dead leader may have
                    // applied a batch whose reply we never relayed.
                    if leader_wait && !sent {
                        if let Some(next) =
                            self.wait_for_leader(Some(node), &mut leader_deadline).await
                        {
                            node = next;
                            continue;
                        }
                    }
                    // Terminal failure for this batch.
                    if self.tx_pin == Some(node) {
                        self.tx_pin = None;
                    }
                    if self.listen_pin == Some(node) {
                        self.listen_pin = None;
                        self.listen_lost = true;
                    }
                    if self.tx_status == b'T' {
                        self.tx_status = b'E';
                    }
                    for p in self.portals.values_mut() {
                        p.suspended = false;
                    }
                    let _ = self
                        .respond_error(
                            write,
                            "08006",
                            "ERROR",
                            "connection to backend lost during batch execution",
                        )
                        .await;
                    return;
                }
            }
        }
    }

    /// Phase 7f Bug #23: bounded leader re-discovery for an unpinned
    /// leader-bound batch. Polls cluster state on demand (serialized
    /// through `ClusterState::poll_lock`, so concurrent sessions
    /// wait for one in-flight round rather than stampeding every
    /// backend) with backoff until a leader other than `exclude`
    /// appears or the shared `deadline` expires. The first call
    /// arms the deadline (`LEADER_RETRY_BUDGET`); later calls for
    /// the same batch reuse it, so retries across one leader
    /// change share a single budget (soft by one poll round: a
    /// single extra round issued after the deadline is allowed,
    /// since rounds snapshot state at issue and can straddle the
    /// election). `None` = budget exhausted with no (other) leader.
    async fn wait_for_leader(
        &mut self,
        exclude: Option<usize>,
        deadline: &mut Option<std::time::Instant>,
    ) -> Option<usize> {
        let started = std::time::Instant::now();
        let dl = match deadline {
            Some(d) => *d,
            None => {
                let d = started + LEADER_RETRY_BUDGET;
                *deadline = Some(d);
                d
            }
        };
        self.log(&format!(
            "wait_for_leader exclude={exclude:?} budget_left_ms={}",
            dl.saturating_duration_since(started).as_millis()
        ));
        let mut backoff = Duration::from_millis(25);
        // Poll rounds reflect node state at round issue, and one
        // round can overrun the deadline by its full duration
        // (e.g. a dead node's admin connect taking ~2s on Windows).
        // Allow exactly one extra round issued after the deadline
        // before giving up, so a round that straddled the election
        // cannot doom the batch; the bound stays soft by one round.
        let mut polls_after_deadline = 0u32;
        loop {
            let now0 = std::time::Instant::now();
            if now0 >= dl && polls_after_deadline >= 1 {
                self.log(&format!(
                    "wait_for_leader exhausted after {}ms (no leader != {exclude:?})",
                    started.elapsed().as_millis()
                ));
                return None;
            }
            // Fast path: a background poll (or another session's
            // on-demand round) may already have found the leader.
            {
                let infos = self.cluster.snapshot().await;
                if let Some(l) = self.leader(&infos) {
                    if Some(l) != exclude {
                        self.log(&format!(
                            "wait_for_leader found node {l} after {}ms (snapshot)",
                            started.elapsed().as_millis()
                        ));
                        return Some(l);
                    }
                }
            }
            let poll_past_deadline = now0 >= dl;
            self.cluster.poll_once().await;
            if poll_past_deadline {
                polls_after_deadline += 1;
            }
            {
                let infos = self.cluster.snapshot().await;
                if let Some(l) = self.leader(&infos) {
                    if Some(l) != exclude {
                        self.log(&format!(
                            "wait_for_leader found node {l} after {}ms (polled)",
                            started.elapsed().as_millis()
                        ));
                        return Some(l);
                    }
                }
            }
            let now = std::time::Instant::now();
            if now >= dl && polls_after_deadline >= 1 {
                self.log(&format!(
                    "wait_for_leader exhausted after {}ms (no leader != {exclude:?})",
                    started.elapsed().as_millis()
                ));
                return None;
            }
            let remaining = dl.saturating_duration_since(now);
            tokio::time::sleep(backoff.min(remaining)).await;
            backoff = (backoff * 2).min(Duration::from_millis(250));
        }
    }

    /// Another node for the single permitted read retry: prefer an
    /// untried eligible replica, else the leader.
    async fn alternate_node(&mut self, _failed: usize, tried: &HashSet<usize>) -> Option<usize> {
        let infos = self.cluster.snapshot().await;
        let replicas: Vec<usize> = self
            .cluster
            .eligible_replicas(&infos)
            .into_iter()
            .filter(|i| !tried.contains(i))
            .collect();
        if let Some(p) = self.pick(&replicas) {
            return Some(p);
        }
        self.leader(&infos).filter(|l| !tried.contains(l))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum StatementStateError {
    /// Backend holds a different definition under the same name:
    /// reconnecting (clean store) + replay fixes it.
    Stale,
    Transport,
    /// The backend rejected the replayed Parse with a SQL error
    /// (alive node, statement not parseable there now).
    Rejected {
        code: String,
        message: String,
    },
    /// #654 round 2: the replayed original definition of a
    /// pre-existing duplicate was rejected by the backend — the
    /// original never landed, so it is not a live statement for
    /// 42P05 purposes. The connection is in error-skip state and
    /// must be resynced (Sync) before reuse on this attempt.
    DeadDup {
        name: String,
        code: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literal_set_config_parsing_for_replay() {
        assert_eq!(
            parse_literal_set_config("SELECT set_config('App.Name', 'v''x', false)"),
            Some(("app.name".to_string(), "v'x".to_string()))
        );
        assert_eq!(
            parse_literal_set_config("select pg_catalog.set_config('a.b','1',FALSE);"),
            Some(("a.b".to_string(), "1".to_string()))
        );
        // Transaction-local and non-literal forms are not replayed.
        assert_eq!(
            parse_literal_set_config("SELECT set_config('a.b', '1', true)"),
            None
        );
        assert_eq!(
            parse_literal_set_config("SELECT set_config('a.b', $1, false)"),
            None
        );
        assert_eq!(
            parse_literal_set_config("SELECT set_config('a.b', '1', false), 2"),
            None
        );
        assert_eq!(
            parse_literal_set_config("SELECT set_config('a b', '1', false)"),
            None
        );
        assert_eq!(parse_literal_set_config("SET a.b = '1'"), None);
    }

    /// #181: byte-index slicing on client-supplied SQL panicked when
    /// the cut fell inside a multi-byte character. Every position
    /// near the `false` boundary (byte 5 of the third argument) and
    /// near the `select`/`set_config` keyword cuts must simply be
    /// `None`, never a panic. Cases use 2-byte (`é`), 3-byte (`€`)
    /// and 4-byte (`🦀`) characters at offsets 0..=7.
    #[test]
    fn literal_set_config_parsing_multibyte_boundaries() {
        for ch in ['é', '€', '🦀'] {
            for pad in 0..=7usize {
                let third = format!("{}{}aaaa", "a".repeat(pad), ch);
                let sql = format!("SELECT set_config('a.b','1',{third})");
                assert_eq!(
                    parse_literal_set_config(&sql),
                    None,
                    "third-arg {third:?} in {sql:?}"
                );
                // Keyword-cut boundaries: multibyte char spanning the
                // `select` (6) and `set_config` (10) split points.
                let lead = format!("{}select set_config('a.b','1',false)", "x".repeat(pad));
                let _ = parse_literal_set_config(&lead);
            }
        }
        // Reviewer's exact panic shapes.
        for sql in [
            "SELECT set_config('a.b','1',aaéé)",
            "SELECT set_config('a.b','1',éééé)",
            "selééect set_config('a.b','1',false)",
            "SELECT set_confié('a.b','1',false)",
            "SELECT set_config('a.b','1',falseé)",
        ] {
            assert_eq!(parse_literal_set_config(sql), None, "{sql:?}");
        }
        // The well-formed literal still parses beside the junk.
        assert_eq!(
            parse_literal_set_config("SELECT set_config('a.b','1',false)"),
            Some(("a.b".to_string(), "1".to_string()))
        );
    }

    /// #181 fuzz: deterministic pseudo-random Unicode strings
    /// (seeded LCG, N=20000) through the parser — no panics, and a
    /// `Some` may only come from the exact literal shape.
    #[test]
    fn literal_set_config_parsing_fuzz_no_panic() {
        const N: usize = 20_000;
        const SEED: u64 = 0x5eed_0176;
        let alphabet: Vec<char> = [
            'a', 'b', 'e', 'f', 'l', 's', 't', 'u', '(', ')', ',', '\'', ' ', ';', '1', '$', 'é',
            '€', '🦀', 'S', 'F', '_', '.', 'p', 'g', 'c', 'a', 't', 'n', 'o', 'i', 'r', 'v',
        ]
        .into_iter()
        .collect();
        let mut state = SEED;
        let mut next = move || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as usize
        };
        let mut some_count = 0usize;
        for _ in 0..N {
            let len = next() % 48;
            let mut sql: String = "SELECT set_config('a.b','1',"
                .chars()
                .take(next() % 29)
                .collect();
            for _ in 0..len {
                sql.push(alphabet[next() % alphabet.len()]);
            }
            if let Some((name, value)) = parse_literal_set_config(&sql) {
                some_count += 1;
                assert!(name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.'));
                assert!(!value.is_empty() || sql.contains("''"));
            }
        }
        eprintln!("fuzz176 N={N} seed={SEED:#x} some={some_count}");
    }

    #[test]
    fn empty_query_response_is_a_flush_terminal() {
        // Parse|Bind|Execute(empty)|Flush: the backend answers
        // ParseComplete, BindComplete and EmptyQueryResponse ('I').
        // 'I' must count as the Execute's terminal or the relay waits
        // forever for a CommandComplete that never comes.
        let msg = |tag| FrontendMsg {
            tag,
            payload: vec![],
            raw: vec![],
        };
        let msgs = vec![msg(b'P'), msg(b'B'), msg(b'E'), msg(b'H')];
        assert_eq!(expected_terminals(&msgs), 3);
        assert!(is_terminal_tag(b'I'));
        assert!(!is_terminal_tag(b'Z'));
        // A non-empty Execute still ends in CommandComplete.
        assert!(is_terminal_tag(b'C'));
    }

    #[test]
    fn consistency_option_parsing() {
        assert_eq!(
            extract_consistency_option("-c esuyo.consistency=leader"),
            Some("leader".to_string())
        );
        assert_eq!(
            extract_consistency_option("-c work_mem=64MB -c esuyo.consistency='seq:42'"),
            Some("seq:42".to_string())
        );
        assert_eq!(extract_consistency_option("-c work_mem=64MB"), None);
        assert_eq!(extract_consistency_option(""), None);
    }

    #[test]
    fn startup_refusal_matches_direct_server() {
        // #165/#512: the greeting applies the one shared validator
        // (PG 18.7 shapes) to direct parameters and `options` alike.
        let refused = |direct: &[(&str, &str)], options: &str| {
            let direct: Vec<(String, String)> = direct
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            startup_refusal(&direct, options)
        };
        // Read-only GUC attempts, direct or via options (55P02),
        // and the bare spaced form (42601).
        for (direct, options) in [
            (&[][..], "-c is_superuser=on"),
            (&[][..], "-c IS_SUPERUSER=off"),
            (&[][..], "-c search_path=public -c is_superuser=on"),
            (&[][..], "-cis_superuser=on"),
            (&[("is_superuser", "on")][..], ""),
        ] {
            assert_eq!(
                refused(direct, options).unwrap().0,
                "55P02",
                "{direct:?} {options:?}"
            );
        }
        assert_eq!(
            refused(&[], "-c is_superuser = on"),
            Some((
                "42601".to_string(),
                "-c is_superuser requires a value".to_string()
            ))
        );
        // Quoted names are ordinary characters to PG: 42704, not 55P02.
        assert_eq!(
            refused(&[], "-c 'is_superuser=on'"),
            Some((
                "42704".to_string(),
                "unrecognized configuration parameter \"'is_superuser\"".to_string()
            ))
        );
        // Bad timeout values refuse 22023 (PG shapes), the spaced
        // bare form 42601; hex values pass (PG base-0 grammar).
        assert_eq!(
            refused(&[], "-c statement_timeout=5sec"),
            Some((
                "22023".to_string(),
                "invalid value for parameter \"statement_timeout\": \"5sec\"".to_string()
            ))
        );
        assert_eq!(
            refused(&[("statement_timeout", "-5ms")], ""),
            Some((
                "22023".to_string(),
                "-5 ms is outside the valid range for parameter \"statement_timeout\" (0 .. 2147483647)".to_string()
            ))
        );
        assert_eq!(
            refused(&[], "-c statement_timeout = 5s"),
            Some((
                "42601".to_string(),
                "-c statement_timeout requires a value".to_string()
            ))
        );
        // Malformed options structure and unknown names.
        assert_eq!(refused(&[], "-c").unwrap().0, "42601");
        assert_eq!(refused(&[], "foo").unwrap().0, "42601");
        assert_eq!(refused(&[], "-c nosuchguc518=1").unwrap().0, "42704");
        assert_eq!(refused(&[("nosuchguc518", "1")], "").unwrap().0, "42704");
        // Controls that must pass.
        assert_eq!(
            refused(&[], "-c statement_timeout=5000 -c lock_timeout=1.5s"),
            None
        );
        assert_eq!(refused(&[], "-c statement_timeout=0x10ms"), None);
        assert_eq!(refused(&[("lock_timeout", "5000")], ""), None);
        assert_eq!(refused(&[("replication", "true")], ""), None);
        assert_eq!(refused(&[], "-c search_path=public"), None);
        assert_eq!(refused(&[], "-c esuyo.is_superuser=on"), None);
        assert_eq!(refused(&[], ""), None);
    }

    #[test]
    fn error_sqlstate_parsing() {
        // ErrorResponse ('E') payload: sequence of field-code byte +
        // NUL-terminated value, terminated by a zero byte. The 'C'
        // field carries the SQLSTATE the Bug #23 retry keys on.
        let mut payload = Vec::new();
        for (code, val) in [
            (b'S', "ERROR"),
            (b'V', "ERROR"),
            (b'C', "25006"),
            (b'M', "cannot execute INSERT in a read-only transaction"),
        ] {
            payload.push(code);
            payload.extend_from_slice(val.as_bytes());
            payload.push(0);
        }
        payload.push(0);
        assert_eq!(
            proto::parse_error_sqlstate(&payload).as_deref(),
            Some("25006")
        );
        // Empty and truncated payloads: no SQLSTATE, never a panic.
        assert_eq!(proto::parse_error_sqlstate(&[]), None);
        assert_eq!(proto::parse_error_sqlstate(b"C2"), None);
        assert_eq!(proto::parse_error_sqlstate(&[0]), None);
    }

    #[test]
    fn batch_listen_cmd_detection() {
        // LISTEN pinning keys off the last LISTEN / UNLISTEN *
        // in a batch (simple Query pieces and Parse queries).
        let q = |sql: &str| {
            let mut payload = sql.as_bytes().to_vec();
            payload.push(0);
            FrontendMsg {
                tag: b'Q',
                payload,
                raw: vec![],
            }
        };
        let p = |sql: &str| {
            let mut payload = vec![0u8]; // empty statement name
            payload.extend_from_slice(sql.as_bytes());
            payload.push(0);
            payload.extend_from_slice(&0i16.to_be_bytes());
            FrontendMsg {
                tag: b'P',
                payload,
                raw: vec![],
            }
        };
        assert_eq!(
            batch_listen_cmd(&[q("LISTEN trades")]),
            Some(ListenCmd::Listen)
        );
        assert_eq!(
            batch_listen_cmd(&[q("  -- note\nlisten Trades; SELECT 1")]),
            Some(ListenCmd::Listen)
        );
        assert_eq!(
            batch_listen_cmd(&[q("UNLISTEN *")]),
            Some(ListenCmd::UnlistenAll)
        );
        // Partial UNLISTEN keeps the pin (conservative).
        assert_eq!(batch_listen_cmd(&[q("UNLISTEN trades")]), None);
        // Extended-protocol Parse carries the LISTEN.
        assert_eq!(batch_listen_cmd(&[p("LISTEN x")]), Some(ListenCmd::Listen));
        // Last effect in the batch wins.
        assert_eq!(
            batch_listen_cmd(&[q("LISTEN a; UNLISTEN *")]),
            Some(ListenCmd::UnlistenAll)
        );
        assert_eq!(
            batch_listen_cmd(&[q("UNLISTEN *; LISTEN b")]),
            Some(ListenCmd::Listen)
        );
        // NOTIFY and unrelated statements do not pin.
        assert_eq!(batch_listen_cmd(&[q("NOTIFY trades, 'x'")]), None);
        assert_eq!(batch_listen_cmd(&[q("SELECT listen FROM t")]), None);
        assert_eq!(batch_listen_cmd(&[]), None);
    }

    #[test]
    fn lost_listen_detection_and_recovery_gate() {
        let q = |sql: &str| {
            let mut payload = sql.as_bytes().to_vec();
            payload.push(0);
            FrontendMsg {
                tag: b'Q',
                payload,
                raw: vec![],
            }
        };
        let p = |sql: &str| {
            let mut payload = vec![0u8];
            payload.extend_from_slice(sql.as_bytes());
            payload.push(0);
            payload.extend_from_slice(&0i16.to_be_bytes());
            FrontendMsg {
                tag: b'P',
                payload,
                raw: vec![],
            }
        };
        // Any UNLISTEN (channel or `*`) acknowledges a lost pin.
        for sql in ["UNLISTEN *", "  -- note\nUNLISTEN trades"] {
            assert!(is_unlisten_sql(sql), "{sql}");
            assert!(batch_has_unlisten(&[q(sql)]), "{sql}");
        }
        assert!(batch_has_unlisten(&[q("SELECT 1; UNLISTEN trades")]));
        assert!(batch_has_unlisten(&[p("UNLISTEN ch")]));
        // Quoted literal / other commands do not recover.
        assert!(!is_unlisten_sql("SELECT 'UNLISTEN *'"));
        assert!(!batch_has_unlisten(&[q("LISTEN ch")]));
        assert!(!batch_has_unlisten(&[q("NOTIFY ch, 'x'")]));
        assert!(!batch_has_unlisten(&[q("SELECT 1")]));
        assert!(!batch_has_unlisten(&[]));

        // A LISTEN pin is deliverable only on a healthy leader or
        // standalone node (review round 2: stale pins are
        // invalidated on snapshot, including a resumed demoted
        // former leader).
        assert!(listen_role_healthy(true, Some(Role::Leader)));
        assert!(listen_role_healthy(true, Some(Role::Standalone)));
        assert!(!listen_role_healthy(true, Some(Role::Replica)));
        assert!(!listen_role_healthy(true, Some(Role::Fenced)));
        assert!(!listen_role_healthy(true, None));
        assert!(!listen_role_healthy(false, Some(Role::Leader)));

        let node = |idx: usize, role: Option<Role>, healthy: bool| NodeInfo {
            idx,
            spec: crate::gateway::NodeSpec::parse("127.0.0.1:1@127.0.0.1:2").expect("spec"),
            role,
            term: 1,
            healthy,
            applied_seq: 0,
            last_seq: 0,
            lag_records: 0,
            lag_ms: 0,
            reads: 0,
            writes: 0,
            in_flight: 0,
        };
        let infos = vec![
            node(0, Some(Role::Replica), true),
            node(1, Some(Role::Leader), true),
            node(2, Some(Role::Leader), false),
            node(3, Some(Role::Standalone), true),
        ];
        // Demoted former leader and unhealthy/missing pins are stale.
        assert!(listen_pin_is_stale(&infos, 0));
        assert!(!listen_pin_is_stale(&infos, 1));
        assert!(listen_pin_is_stale(&infos, 2));
        assert!(!listen_pin_is_stale(&infos, 3));
        assert!(listen_pin_is_stale(&infos, 99));
    }

    #[test]
    fn combine_rules() {
        assert_eq!(
            combine(RouteDecision::Other, Class::Read),
            RouteDecision::ReadRoute
        );
        assert_eq!(
            combine(RouteDecision::Other, Class::Write),
            RouteDecision::LeaderBound
        );
        assert_eq!(
            combine(RouteDecision::ReadRoute, Class::Begin { read_only: true }),
            RouteDecision::ReadRoute
        );
        assert_eq!(
            combine(RouteDecision::Other, Class::Begin { read_only: false }),
            RouteDecision::LeaderBound
        );
        assert_eq!(
            combine(RouteDecision::ReadRoute, Class::Session),
            RouteDecision::ReadRoute
        );
    }

    #[tokio::test]
    async fn read_password_times_out_on_silent_peer() {
        // Regression: pre-auth reads had no deadline, so a silent peer
        // could hold a gateway connection permit forever.
        let (_client, mut server) = tokio::io::duplex(64);
        let task = tokio::spawn(async move {
            read_password(
                &mut server,
                1024,
                tokio::time::Instant::now() + Duration::from_millis(100),
            )
            .await
        });
        match tokio::time::timeout(Duration::from_secs(2), task).await {
            Ok(joined) => assert_eq!(joined.expect("password task"), None),
            Err(_) => panic!("read_password hung on a silent peer"),
        }
    }

    #[tokio::test]
    async fn read_password_accepts_valid_frame_before_deadline() {
        let (mut client, mut server) = tokio::io::duplex(64);
        let mut frame = vec![b'p'];
        frame.extend_from_slice(&12i32.to_be_bytes());
        frame.extend_from_slice(b"hunter2\0");
        client
            .write_all(&frame)
            .await
            .expect("write password frame");
        let got = tokio::time::timeout(
            Duration::from_secs(1),
            read_password(
                &mut server,
                1024,
                tokio::time::Instant::now() + Duration::from_secs(5),
            ),
        )
        .await
        .expect("password read timed out")
        .expect("password present");
        assert_eq!(got, "hunter2");
    }

    #[tokio::test]
    async fn auth_frame_reads_use_the_small_auth_bound() {
        // Regression: the password/SCRAM reads used to pass the 64 MiB
        // post-auth `max_frame_bytes`, so an unauthenticated client
        // could announce a huge frame and force a large allocation
        // before authenticating. The auth path must use a small bound.
        const { assert!(AUTH_FRAME_BYTES <= 128 * 1024) };
        let (mut client, mut server) = tokio::io::duplex(64);
        let len = (AUTH_FRAME_BYTES + 1024) as i32 + 4;
        let mut frame = vec![b'p'];
        frame.extend_from_slice(&len.to_be_bytes());
        client
            .write_all(&frame)
            .await
            .expect("write oversized auth header");
        let got = tokio::time::timeout(
            Duration::from_secs(1),
            read_frame_payload(
                &mut server,
                AUTH_FRAME_BYTES,
                tokio::time::Instant::now() + Duration::from_secs(2),
            ),
        )
        .await
        .expect("auth frame read hung on an oversized header");
        assert!(got.is_none(), "oversized pre-auth frame was accepted");
    }

    #[test]
    fn stmt_invalidation_parsing() {
        assert_eq!(
            stmt_invalidation("DEALLOCATE s1"),
            Some(StmtInvalidation::Name("s1".to_string()))
        );
        assert_eq!(
            stmt_invalidation("DEALLOCATE PREPARE s1;"),
            Some(StmtInvalidation::Name("s1".to_string()))
        );
        assert_eq!(
            stmt_invalidation("deallocate \"s2\""),
            Some(StmtInvalidation::Name("s2".to_string()))
        );
        assert_eq!(
            stmt_invalidation("DEALLOCATE ALL"),
            Some(StmtInvalidation::All)
        );
        assert_eq!(stmt_invalidation("DEALLOCATE"), Some(StmtInvalidation::All));
        assert_eq!(
            stmt_invalidation("DISCARD ALL"),
            Some(StmtInvalidation::All)
        );
        assert_eq!(stmt_invalidation("DISCARD TEMP"), None);
        assert_eq!(stmt_invalidation("SELECT * FROM trades"), None);
        assert_eq!(
            stmt_invalidation("/* x */ DEALLOCATE s9"),
            Some(StmtInvalidation::Name("s9".to_string()))
        );
        // A statement merely containing the words is not one.
        assert_eq!(stmt_invalidation("SELECT 'DEALLOCATE s1'"), None);
    }
}
