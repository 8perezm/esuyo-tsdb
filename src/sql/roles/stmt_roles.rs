use super::*;

// ---------------------------------------------------------------------------
// Role/grant statements (intercepted before the planner)
// ---------------------------------------------------------------------------

pub(super) fn command(tag: &str) -> Result<QueryResult> {
    Ok(QueryResult::Command {
        tag: tag.to_string(),
        rows_affected: 0,
    })
}

pub(super) fn parse_error(msg: impl Into<String>) -> Error {
    Error::Parse(msg.into())
}

/// Whether an unquoted `ALTER ROLE ... SET` value word is a bare
/// numeric literal in PostgreSQL's scanner sense (decimal with
/// optional fraction/exponent, `0x`/`0b` base-0 forms, optional
/// sign, leading-dot fraction). Used to tell a valid bare numeric
/// (`= 5`, `= 1e3`, `= 0x10`) from trailing junk (`= 5s`).
fn bare_numeric_literal(w: &str) -> bool {
    let s = w.strip_prefix(['-', '+']).unwrap_or(w);
    if s.is_empty() {
        return false;
    }
    if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        let mut parts = hex.split('.');
        let int = parts.next().unwrap_or_default();
        let frac = parts.next();
        return !int.is_empty()
            && int.chars().all(|c| c.is_ascii_hexdigit())
            && parts.next().is_none()
            && frac.is_none_or(|f| !f.is_empty() && f.chars().all(|c| c.is_ascii_hexdigit()));
    }
    if let Some(bin) = s.strip_prefix("0b").or_else(|| s.strip_prefix("0B")) {
        return !bin.is_empty() && bin.chars().all(|c| c == '0' || c == '1');
    }
    let b = s.as_bytes();
    let mut i = 0usize;
    let mut digits = 0usize;
    while i < b.len() && b[i].is_ascii_digit() {
        i += 1;
        digits += 1;
    }
    if i < b.len() && b[i] == b'.' {
        i += 1;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
            digits += 1;
        }
    }
    if digits == 0 {
        return false;
    }
    if i < b.len() && (b[i] == b'e' || b[i] == b'E') {
        i += 1;
        if i < b.len() && (b[i] == b'-' || b[i] == b'+') {
            i += 1;
        }
        let start = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == start {
            return false;
        }
    }
    i == b.len()
}

/// Whether an unquoted value word starts like a numeric literal but
/// is not one (`5s`, `5000ms`, `5e`): PostgreSQL's scanner refuses
/// these with `42601 trailing junk after numeric literal` (#545),
/// even though the same text quoted is a valid timeout value.
fn bare_numeric_junk(w: &str) -> bool {
    let s = w.strip_prefix(['-', '+']).unwrap_or(w);
    let starts_numeric = s.bytes().next().is_some_and(|b| b.is_ascii_digit())
        || (s.starts_with('.') && s.as_bytes().get(1).is_some_and(|b| b.is_ascii_digit()));
    starts_numeric && !bare_numeric_literal(w)
}

#[derive(Default)]
pub(super) struct RoleOptions {
    pub(super) login: Option<bool>,
    pub(super) superuser: Option<bool>,
    pub(super) inherit: Option<bool>,
    pub(super) createrole: Option<bool>,
    pub(super) createdb: Option<bool>,
    pub(super) connlimit: Option<i64>,
    pub(super) valid_until_ns: Option<Option<i64>>,
    password: Option<Option<String>>,
    in_role: Vec<String>,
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
    pub(super) fn mutate_catalog<F>(&self, mut f: F) -> Result<(RoleCatalog, RoleCatalog, u64)>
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
            crate::log_line!(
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
            // #505: catalog-mutating role DDL commits straight to
            // the local roles file, ahead of the planner poison
            // gate; refuse it on an apply-poisoned node (checked
            // before any explicit-transaction publish below, which
            // is itself a write). Session-local SET/RESET ROLE
            // (ddl_what == None) stays allowed.
            if let Some(e) = self.apply_poison_error() {
                return Some(Err(e));
            }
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
        // #505: ALTER ... OWNER TO commits to the role catalog
        // immediately, like role DDL; refuse it when poisoned
        // (before the publish-first step below).
        if let Some(e) = self.apply_poison_error() {
            return Some(Err(e));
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
            // either operator memory budget (query or result —
            // round 2 F3: they must match) through ALTER ROLE ...
            // SET either (PostgreSQL SUSET rule, 42501). The token
            // scan covers multi-SET forms too. RESET (restore the
            // default) stays allowed.
            if cur.peek_word() == Some("set") && !ident.superuser {
                let rest = &cur.toks[cur.pos..];
                for (i, tok) in rest.iter().enumerate() {
                    let lname = match tok {
                        Tok::Word(w) | Tok::Ident(w) => w.to_ascii_lowercase(),
                        _ => continue,
                    };
                    let operator = match lname.as_str() {
                        "esuyo_query_memory_limit" => self.options.query_memory_limit_bytes,
                        "esuyo_result_memory_limit" => self.options.result_memory_limit_bytes,
                        _ => continue,
                    };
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
                        return Err(permission_denied(format!(
                            "permission denied to set parameter \"{lname}\""
                        )));
                    }
                }
            }
            // #318/round-2 F1 + #513 (merged): the integer-ms
            // timeout GUCs AND the three esuyo limit/precision GUCs
            // ARE stored (as ROLEGUC catalog rows) and seeded into
            // new wire sessions at login, unlike the general no-op
            // above — one stored list, one validation/canonicalisation
            // path below (the round-2 validate-but-do-not-store scan
            // for the esuyo names is subsumed by storage). Forms:
            // `SET <guc> [=|TO] <value|DEFAULT>`, `RESET <guc>|ALL`.
            // Anything else (other names, extra tokens) keeps the
            // historic accepted no-op; the esuyo names additionally
            // refuse an unknown role instead of being ignored (#513).
            // #551: a start-only name (`port` postmaster, the internal
            // names) instead refuses `55P02` in every single-name
            // form (PG 18.7 oracle), after the syntax checks below —
            // `RESET ALL` still succeeds. #545: the value must be
            // introduced by `TO`/`=` and be a quoted string, a bare
            // numeric literal, or an identifier; an unquoted
            // `<number><unit>` refuses `42601` trailing junk.
            {
                const TIMEOUT_GUCS: [&str; 7] = crate::sql::session_guc::TIMEOUT_GUCS;
                const ESUYO_GUCS: [&str; 3] = [
                    "esuyo_query_memory_limit",
                    "esuyo_result_memory_limit",
                    "esuyo_timestamp_precision",
                ];
                let stored_gucs: Vec<&'static str> = TIMEOUT_GUCS
                    .iter()
                    .chain(ESUYO_GUCS.iter())
                    .copied()
                    .collect();
                let is_set = cur.peek_word() == Some("set");
                let mut probe = Cursor {
                    toks: cur.toks,
                    pos: cur.pos,
                };
                probe.eat_word(if is_set { "set" } else { "reset" });
                // Round 2: a second SET/RESET clause after a stored
                // GUC pair is a PostgreSQL syntax error (42601,
                // oracle-measured), never an accepted no-op — the
                // non-superuser ceiling scan above has already
                // refused any raising multi-SET with 42501.
                let mut multi_clause: Option<String> = None;
                // #527: an unexpected extra token after the value (or
                // after RESET) is a PostgreSQL syntax error at that
                // token (42601, PG 18.7 oracle: `SET x = 1 hour`
                // errors at "hour"), never an accepted no-op that
                // silently ignores the requested timeout.
                let mut extra_token: Option<String> = None;
                // #545: scanner-level trailing junk (`5s` unquoted).
                let mut trailing_junk: Option<String> = None;
                // #551: start-only name whose single-name form passed
                // every syntax check; refused 55P02 after them.
                let mut immutable_msg: Option<String> = None;
                let mut at_end_of_input = false;
                let peek_text = |probe: &Cursor<'_>| -> String {
                    match probe.peek() {
                        Some(Tok::Word(w) | Tok::Ident(w) | Tok::Str(w)) => w.clone(),
                        Some(Tok::Sym(c)) => c.to_string(),
                        None => String::new(),
                    }
                };
                // action: (guc names to touch, Some(value)=set / None=remove)
                let action: Option<(Vec<&'static str>, Option<String>)> = (|| {
                    let gname = probe.ident()?.to_ascii_lowercase();
                    if !is_set && gname == "all" {
                        if !probe.at_end()
                            && matches!(probe.peek_word(), Some("set") | Some("reset"))
                        {
                            multi_clause = probe.peek_word().map(|w| w.to_string());
                        } else if !probe.at_end() {
                            extra_token = Some(peek_text(&probe));
                        }
                        return probe.at_end().then_some((stored_gucs.clone(), None));
                    }
                    let msg = crate::sql::session_guc::immutable_setting_message(&gname);
                    let guc = stored_gucs.iter().find(|g| **g == gname).copied();
                    // Other names keep the historic accepted no-op.
                    if guc.is_none() && msg.is_none() {
                        return None;
                    }
                    if !is_set {
                        if !probe.at_end()
                            && matches!(probe.peek_word(), Some("set") | Some("reset"))
                        {
                            multi_clause = probe.peek_word().map(|w| w.to_string());
                        } else if !probe.at_end() {
                            extra_token = Some(peek_text(&probe));
                        }
                        if probe.at_end() {
                            if let Some(m) = msg {
                                immutable_msg = Some(m);
                                return None;
                            }
                            return Some((vec![guc.unwrap()], None));
                        }
                        return None;
                    }
                    // The value must be introduced by TO or `=`
                    // (PG 18.7: `SET x '5s'` is 42601 at the value;
                    // `= = '5s'` is 42601 at the second `=`).
                    let separated = probe.eat_word("to") || probe.eat_sym('=');
                    if !separated {
                        if probe.at_end() {
                            at_end_of_input = true;
                        } else {
                            extra_token = Some(peek_text(&probe));
                        }
                        return None;
                    }
                    let value: String = if probe.peek() == Some(&Tok::Sym('.'))
                        && matches!(
                            probe.toks.get(probe.pos + 1),
                            Some(Tok::Word(w))
                                if w.bytes().next().is_some_and(|b| b.is_ascii_digit())
                        ) {
                        // Leading-dot bare numeric (`.5`).
                        probe.next();
                        match probe.next() {
                            Some(Tok::Word(w)) => {
                                let v = format!(".{w}");
                                if bare_numeric_junk(&v) {
                                    trailing_junk = Some(v);
                                    return None;
                                }
                                v
                            }
                            _ => String::new(),
                        }
                    } else {
                        match probe.next() {
                            None => {
                                at_end_of_input = true;
                                return None;
                            }
                            Some(Tok::Word(w)) => {
                                if bare_numeric_junk(&w) {
                                    trailing_junk = Some(w);
                                    return None;
                                }
                                w
                            }
                            Some(Tok::Ident(w) | Tok::Str(w)) => w,
                            Some(Tok::Sym(c)) => {
                                extra_token = Some(c.to_string());
                                return None;
                            }
                        }
                    };
                    if !probe.at_end() && matches!(probe.peek_word(), Some("set") | Some("reset")) {
                        multi_clause = probe.peek_word().map(str::to_string);
                        return None;
                    }
                    if !probe.at_end() {
                        extra_token = Some(peek_text(&probe));
                        return None;
                    }
                    // An empty quoted value (`= ''`) reaches the
                    // validators below and refuses 22023 there, as
                    // PostgreSQL does, instead of falling through to
                    // the historic accepted no-op (#527).
                    if let Some(m) = msg {
                        immutable_msg = Some(m);
                        return None;
                    }
                    let guc = guc.unwrap();
                    if value.eq_ignore_ascii_case("default") {
                        Some((vec![guc], None))
                    } else {
                        Some((vec![guc], Some(value)))
                    }
                })();
                if let Some(junk) = trailing_junk {
                    return Err(parse_error(format!(
                        "trailing junk after numeric literal at or near \"{junk}\""
                    )));
                }
                if let Some(clause) = multi_clause {
                    return Err(parse_error(format!(
                        "syntax error at or near \"{}\"",
                        clause.to_uppercase()
                    )));
                }
                if let Some(tok) = extra_token {
                    return Err(parse_error(format!("syntax error at or near \"{tok}\"")));
                }
                if at_end_of_input {
                    return Err(parse_error("syntax error at end of input"));
                }
                // #551: syntax is clean, so the start-only refusal
                // applies — but a missing role refuses 42704 first
                // (PG 18.7 oracle order).
                if let Some(msg) = immutable_msg {
                    if self.role_def(&name).is_none() && name != ident.bootstrap_user {
                        return Err(Error::UndefinedRole(name.clone()));
                    }
                    return Err(Error::ParameterCannotBeChanged(msg));
                }
                if let Some((gucs, value)) = action {
                    if self.role_def(&name).is_some() || name == ident.bootstrap_user {
                        // #345: ALTER ROLE shares the canonical
                        // store: validate + canonicalise before
                        // storing (22023 via InvalidParameterValue).
                        let value = match &value {
                            Some(v) => {
                                let gname = gucs[0];
                                let canonical = if ESUYO_GUCS.contains(&gname) {
                                    // #513 under the #354 rules: same
                                    // 22023 shape as the timeouts;
                                    // memory limits store canonical
                                    // bytes, precision only 6/9.
                                    if gname == "esuyo_timestamp_precision" {
                                        if v == "6" || v == "9" {
                                            v.clone()
                                        } else {
                                            return Err(Error::InvalidParameterValue(format!(
                                                "invalid value for parameter \"{gname}\": \"{v}\""
                                            )));
                                        }
                                    } else {
                                        crate::sql::mem_budget::parse_limit(v)
                                            .map(|n| n.to_string())
                                            .ok_or_else(|| {
                                                Error::InvalidParameterValue(format!(
                                                    "invalid value for parameter \"{gname}\": \"{v}\""
                                                ))
                                            })?
                                    }
                                } else {
                                    crate::sql::session_guc::canonical_timeout_guc_value(gname, v)
                                        .map_err(|e| {
                                        Error::InvalidParameterValue(e.message(gname, v))
                                    })?
                                };
                                Some(canonical)
                            }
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
                    } else if gucs.iter().any(|g| ESUYO_GUCS.contains(g)) {
                        // #513: a stored-and-seeded-at-login GUC for
                        // a role that does not exist must be refused,
                        // never accepted and ignored.
                        return Err(Error::UndefinedRole(name.clone()));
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
}
