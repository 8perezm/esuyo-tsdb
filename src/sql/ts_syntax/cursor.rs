use super::*;

/// Cursor over extracted clauses shared with the planner (via
/// `PlanCtx`). Clauses are consumed by SELECT scope: the planner maps
/// each AST `Select` node to its pre-parser scope id (preorder
/// traversal assigns the same ids) and enters that scope while
/// planning it. Anything left over after planning means a clause
/// appeared where the planner never looks (misplaced) and is reported
/// as an error by [`Self::finish`].
pub struct TsCursor {
    pub(super) samples: HashMap<usize, SampleSpec>,
    pub(super) latests: HashMap<usize, LatestSpec>,
    pub(super) asofs: HashMap<(usize, usize), AsofSpec>,
    pub(super) window_joins: HashMap<(usize, usize), WindowJoinSpec>,
    pub(super) cluster_by: Option<String>,
    pub(super) alter_usings: Vec<String>,
    pub(super) insert_alias: Option<String>,
    matview_create: Option<MatViewCreateSpec>,
    scope_map: HashMap<usize, usize>,
    current_scope: Option<usize>,
    asof_next: HashMap<usize, usize>,
}

impl TsCursor {
    pub fn new(extras: TsExtras) -> Self {
        TsCursor {
            samples: extras.samples,
            latests: extras.latests,
            asofs: extras.asofs,
            window_joins: extras.window_joins,
            cluster_by: extras.cluster_by,
            alter_usings: extras.alter_usings,
            insert_alias: extras.insert_alias,
            matview_create: extras.matview_create,
            scope_map: HashMap::new(),
            current_scope: None,
            asof_next: HashMap::new(),
        }
    }

    pub fn empty() -> Self {
        Self::new(TsExtras::default())
    }

    /// Install the AST-pointer -> scope-id map (built by the planner
    /// via preorder traversal of the parsed statement).
    pub fn set_scope_map(&mut self, map: HashMap<usize, usize>) {
        self.scope_map = map;
    }

    /// Scope id for an AST `Select` node address, if mapped.
    pub fn scope_for_select(&self, ptr: usize) -> Option<usize> {
        self.scope_map.get(&ptr).copied()
    }

    /// Enter `scope`, returning the previous current scope.
    pub fn enter_scope(&mut self, scope: Option<usize>) -> Option<usize> {
        std::mem::replace(&mut self.current_scope, scope)
    }

    /// Restore the scope saved by [`Self::enter_scope`].
    pub fn exit_scope(&mut self, prev: Option<usize>) {
        self.current_scope = prev;
    }

    pub fn pop_sample(&mut self) -> Option<SampleSpec> {
        let scope = self.current_scope?;
        self.samples.remove(&scope)
    }

    pub fn pop_latest(&mut self) -> Option<LatestSpec> {
        let scope = self.current_scope?;
        self.latests.remove(&scope)
    }

    /// Take the `CLUSTER BY (<col>)` clause, if any (consumed by
    /// `CREATE TABLE` planning).
    pub fn pop_cluster_by(&mut self) -> Option<String> {
        self.cluster_by.take()
    }

    /// Take the `INSERT INTO t [[AS] alias]` target alias (consumed
    /// by INSERT planning; `None` for statements without one).
    pub fn pop_insert_alias(&mut self) -> Option<String> {
        self.insert_alias.take()
    }

    /// Take the `CREATE MATERIALIZED VIEW` spec (consumed by
    /// CREATE VIEW planning when the view is materialized).
    pub fn pop_matview_create(&mut self) -> Option<MatViewCreateSpec> {
        self.matview_create.take()
    }

    /// Drop leftover per-SELECT specs (SAMPLE BY / LATEST ON /
    /// ASOF / WINDOW JOIN) extracted from a defining query that
    /// the planner re-plans from its original text with a fresh
    /// cursor instead of consuming this statement's specs
    /// (`CREATE MATERIALIZED VIEW … AS <query>`). The fresh
    /// re-plan validates/consumes them; leftovers here would
    /// otherwise trip [`Self::finish`] as "misplaced".
    pub fn discard_query_specs(&mut self) {
        self.samples.clear();
        self.latests.clear();
        self.asofs.clear();
        self.window_joins.clear();
    }

    /// Take the next stripped `ALTER ... TYPE ... USING` expression
    /// text, in textual order (consumed by ALTER planning).
    pub fn pop_alter_using(&mut self) -> Option<String> {
        if self.alter_usings.is_empty() {
            None
        } else {
            Some(self.alter_usings.remove(0))
        }
    }

    /// Take the spec for the next ASOF-shaped join in this scope, in
    /// textual order. ASOF/LT and WINDOW JOIN specs share the ordinal
    /// space (both reach the planner as `JoinOperator::AsOf`), so the
    /// planner calls this once per such join and learns which kind it
    /// is. `None` = a natively written `ASOF JOIN … MATCH_CONDITION`
    /// with no pre-parser spec.
    pub fn pop_asof_or_window(&mut self) -> Option<AsOfOrWindowSpec> {
        let scope = self.current_scope?;
        let ord_entry = self.asof_next.entry(scope).or_insert(0);
        let ord = *ord_entry;
        *ord_entry = ord + 1;
        if let Some(w) = self.window_joins.remove(&(scope, ord)) {
            Some(AsOfOrWindowSpec::Window(w))
        } else {
            self.asofs.remove(&(scope, ord)).map(AsOfOrWindowSpec::Asof)
        }
    }

    /// Error if any extracted clause was never consumed by the planner.
    pub fn finish(&self) -> Result<()> {
        if let Some(s) = self.samples.values().next() {
            let what = match s.calendar {
                Some(c) => format!("calendar {c:?}"),
                None => format!("interval {} ns", s.interval_ns),
            };
            return Err(Error::Unsupported(format!(
                "misplaced SAMPLE BY clause ({what}) with no enclosing SELECT to apply it to"
            )));
        }
        if let Some(l) = self.latests.values().next() {
            return Err(Error::Unsupported(format!(
                "misplaced LATEST ON clause (timestamp column {:?}) with no enclosing SELECT to apply it to",
                l.ts_col
            )));
        }
        if !self.asofs.is_empty() {
            return Err(Error::Unsupported(
                "misplaced ASOF JOIN clause with no enclosing FROM to apply it to".to_string(),
            ));
        }
        if !self.window_joins.is_empty() {
            return Err(Error::Unsupported(
                "misplaced WINDOW JOIN clause with no enclosing FROM to apply it to".to_string(),
            ));
        }
        if let Some(col) = &self.cluster_by {
            return Err(Error::Unsupported(format!(
                "misplaced CLUSTER BY ({col}) clause with no CREATE TABLE to apply it to"
            )));
        }
        if !self.alter_usings.is_empty() {
            return Err(Error::Unsupported(
                "misplaced ALTER ... TYPE ... USING expression with no ALTER COLUMN to apply it to"
                    .to_string(),
            ));
        }
        if self.matview_create.is_some() {
            return Err(Error::Unsupported(
                "misplaced CREATE MATERIALIZED VIEW options with no CREATE MATERIALIZED VIEW to apply them to"
                    .to_string(),
            ));
        }
        Ok(())
    }
}

/// Shared cursor handle threaded through `PlanCtx`.
pub type SharedTsCursor = Arc<Mutex<TsCursor>>;

pub fn lock_cursor(cursor: &SharedTsCursor) -> std::sync::MutexGuard<'_, TsCursor> {
    match cursor.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}
