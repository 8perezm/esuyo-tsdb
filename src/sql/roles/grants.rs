use super::*;

impl crate::Engine {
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

    pub(super) fn stmt_grant(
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

    pub(super) fn stmt_create_sequence(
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

    pub(super) fn stmt_drop_sequence(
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
        // #177: capture allocator ids before removal so every
        // session's currval/lastval state for these sequences can be
        // invalidated once the drop commits (PG 18.7 semantics).
        let seq_ids: Vec<u64> = names
            .iter()
            .filter_map(|n| ident.catalog.sequences.get(n).map(|d| d.id))
            .collect();
        let (cat, base, ticket) = self.mutate_catalog(|cat, _eng| {
            for n in &names {
                cat.sequences.remove(n);
                cat.owners.remove(n);
                cat.sequence_grants.retain(|(s, _), _| s != n);
                cat.sequence_grant_grantors.retain(|(s, _, _), _| s != n);
            }
            Ok(())
        })?;
        let committed = crate::sql::exec::commit_role_catalog(
            self,
            cat,
            &base,
            ticket,
            "DROP SEQUENCE",
            cancel,
        );
        if committed.is_ok() {
            for id in &seq_ids {
                self.sequences().forget_sequence(*id);
            }
        }
        committed
    }

    pub(super) fn stmt_alter_default_privileges(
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
