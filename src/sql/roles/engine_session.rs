use super::*;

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
    pub(super) fn synth_bootstrap_def(&self, name: &str) -> RoleDef {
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

    /// The ONE store-side resolution path for per-role limits
    /// (#513 round 2): for each name, the session store value
    /// becomes `user`'s stored ALTER ROLE value, or is cleared
    /// (server default) when the role stores none. Called at
    /// session registration (login), on a FLOOR authorization
    /// rebase (the gateway's login equivalent), on DISCARD ALL
    /// identity reset, and after embedded RESET of a limit.
    /// The wire layer mirrors the same resolution into session
    /// params via `resolve_role_limits` (pg/session.rs). Plain
    /// SET ROLE / SET SESSION AUTHORIZATION deliberately do NOT
    /// call this: PostgreSQL keeps the login boot values across
    /// authorization switches (oracle-measured round 2).
    pub(crate) fn resolve_role_limits_store(&self, sid: u64, user: &str, names: &[&str]) {
        for &guc in names {
            self.session_guc_reset(sid, Some(guc));
            if let Some(v) = self.role_guc_get(user, guc) {
                self.session_guc_set(sid, guc, &v, false);
            }
        }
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

    fn roles_bak_file(&self) -> Option<std::path::PathBuf> {
        self.backend().root().map(|r| r.join(".roles.bak"))
    }

    fn path_with_suffix(path: &std::path::Path, suffix: &str) -> std::path::PathBuf {
        let mut os = path.as_os_str().to_owned();
        os.push(suffix);
        std::path::PathBuf::from(os)
    }

    /// Load `<root>/.roles` into memory (called at open and after a
    /// snapshot swap; a missing file means the empty catalog).
    ///
    /// Issue #616 — fail closed, never fail open: a present-but-
    /// malformed `.roles` (bad line, checksum mismatch from a
    /// truncated/torn/edited file, invalid UTF-8, unreadable) must
    /// NOT start an empty catalog (that silently drops every role
    /// and grant once the WAL records are compacted away). Instead:
    /// recover from `<root>/.roles.bak` when it strict-parses — it
    /// is the same-version copy written in the same proven unit as
    /// `.roles`, so recovery cannot lose an acked mutation (a
    /// persist interrupted before its directory sync was never
    /// acked, and `.roles` then still holds the previous version
    /// or the new copy in both files) — and rewrite `.roles` from
    /// it on writer opens; otherwise refuse to open with a clear
    /// message. A torn `.roles.tmp`/`.roles.bak.tmp` leftover is
    /// ignored: the rename publish means `.roles` is always a
    /// complete fsynced file, so a power cut mid-persist still boots.
    pub(crate) fn load_roles(&self) -> Result<()> {
        let Some(path) = self.roles_dir_file() else {
            self.install_loaded_roles(RoleCatalog::default());
            return Ok(());
        };
        let bak_path = self
            .roles_bak_file()
            .expect("bak path exists wherever .roles does");
        enum Probe {
            Missing,
            Ok(Box<RoleCatalog>),
            Bad(String),
        }
        fn probe(path: &std::path::Path) -> Probe {
            match std::fs::read(path) {
                Ok(bytes) => match String::from_utf8(bytes) {
                    Ok(text) => match RoleCatalog::parse_file(&text) {
                        Some(cat) => Probe::Ok(Box::new(cat)),
                        None => Probe::Bad("malformed catalog or checksum mismatch".to_string()),
                    },
                    Err(e) => Probe::Bad(format!("invalid UTF-8: {e}")),
                },
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Probe::Missing,
                Err(e) => Probe::Bad(format!("unreadable: {e}")),
            }
        }
        let refuse = |why: String| {
            Error::CorruptLog(format!(
                "refusing to start: {} ({why}); starting with an empty role catalog \
                 would silently lose every role and grant. Recovery: restore a \
                 verified .roles or .roles.bak from a backup, snapshot or replica, \
                 or remove both files only if you intend to discard all roles \
                 and grants",
                path.display()
            ))
        };
        let (cat, recovered, why) = match probe(&path) {
            Probe::Ok(cat) => (*cat, false, String::new()),
            Probe::Missing => match probe(&bak_path) {
                // No .roles ever persisted and no backup copy: the
                // normal pre-roles case.
                Probe::Missing => {
                    let cat = RoleCatalog {
                        next_oid: 11,
                        ..Default::default()
                    };
                    (cat, false, String::new())
                }
                Probe::Ok(cat) => (*cat, true, ".roles is missing".to_string()),
                Probe::Bad(e) => {
                    return Err(refuse(format!(
                        ".roles is missing and .roles.bak is unusable ({e})"
                    )));
                }
            },
            Probe::Bad(e) => match probe(&bak_path) {
                Probe::Ok(cat) => (*cat, true, e),
                Probe::Missing => {
                    return Err(refuse(format!(
                        "malformed .roles ({e}) and no verified .roles.bak exists"
                    )));
                }
                Probe::Bad(be) => {
                    return Err(refuse(format!(
                        "malformed .roles ({e}) and .roles.bak is also unusable ({be})"
                    )));
                }
            },
        };
        if recovered {
            crate::log_line!(
                "warning: recovered role catalog VERSION {} from verified .roles.bak \
                 ({why}); {}",
                cat.version,
                if self.is_read_only() {
                    ".roles will be rewritten on the next catalog persist"
                } else {
                    "rewriting .roles from the backup copy"
                }
            );
        }
        self.install_loaded_roles(cat.clone());
        if recovered && !self.is_read_only() {
            // Repair the primary from the verified copy so the next
            // open is clean (and both files match again).
            self.write_roles_file(&cat)?;
        }
        Ok(())
    }

    /// Install a catalog loaded from disk: live in memory, and its
    /// version marked durable (`persisted_version`) because the
    /// verified file (`.roles` or `.roles.bak`) already holds it.
    fn install_loaded_roles(&self, cat: RoleCatalog) {
        let version = cat.version;
        *self.roles.write().unwrap_or_else(|p| p.into_inner()) = Arc::new(cat);
        let mut st = self
            .roles_commit_lock
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        st.persisted_version = st.persisted_version.max(version);
    }

    pub(super) fn commit_state(&self) -> std::sync::MutexGuard<'_, RolesCommitState> {
        self.roles_commit_lock
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }

    /// Write one `.roles` temp file (0600, fsynced) for the atomic
    /// rename publish in [`Self::write_roles_file`].
    fn write_roles_tmp_file(tmp: &std::path::Path, text: &str) -> Result<()> {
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
        let mut f = opts.open(tmp)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            // Tighten a pre-existing tmp left by an older build.
            f.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
        f.write_all(text.as_bytes())?;
        f.sync_all()?;
        Ok(())
    }

    /// Physical `.roles` write (atomic temp-file + rename + fsync,
    /// like `.views/`). Callers hold `roles_file_lock`; in-memory
    /// engines keep the catalog in RAM only. Does not touch
    /// `persisted_version` — callers update it after success.
    ///
    /// Issue #616: the same serialized bytes are published to BOTH
    /// `.roles` and `.roles.bak` (the verified recovery copy
    /// `load_roles` falls back to) as ONE proven unit: both temps
    /// are fsynced, both renames land, then the single parent-dir
    /// sync proves both entries (still exactly one root sync per
    /// persist — see the #430 step test). A power cut before the
    /// sync leaves only complete fsynced files (old or new in
    /// each slot) and was never acked; after it, both slots hold
    /// the acked version byte-identically.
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
            let bak_path = Self::path_with_suffix(&path, ".bak");
            let text = cat.serialize();
            Self::write_roles_tmp_file(&Self::path_with_suffix(&path, ".tmp"), &text)?;
            Self::write_roles_tmp_file(&Self::path_with_suffix(&bak_path, ".tmp"), &text)?;
            // Register the `.bak` entry unproven BEFORE its rename,
            // like `.roles` below: the one parent sync proves both.
            crate::partition::mark_entry_unproven(&bak_path);
            std::fs::rename(Self::path_with_suffix(&path, ".tmp"), &path)?;
            std::fs::rename(Self::path_with_suffix(&bak_path, ".tmp"), &bak_path)?;
            if let Some(parent) = path.parent() {
                // #430: the rename publish + this root sync are one
                // proven unit for the `.roles` file entry: register
                // before syncing so a failed sync leaves the file
                // unproven for the next persist (which re-syncs
                // unconditionally and clears the mark). No file
                // rollback: the renames already published this
                // catalog over the previous files, so removing them
                // would lose more than the failed sync does. The
                // same sync proves the `.roles.bak` entry (same
                // parent dir), cleared only after it succeeds.
                crate::partition::prove_entry_unit(&path, &[parent.to_path_buf()], || {})?;
                crate::partition::clear_entry_unproven(&bak_path);
            } else {
                crate::partition::clear_entry_unproven(&bak_path);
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
            // #601: "already live" must not mean "never persisted".
            // On the proposer's own apply the in-memory catalog is
            // the optimistic install, and returning here without
            // writing `<root>/.roles` left the file at the older
            // version forever — so every path that drops the WAL
            // record (online backup / snapshot cut, admin compact,
            // WAL retention, a follower bootstrapped from a
            // snapshot) silently lost the roles, grants, sequence
            // definitions and owners the record carried, while a
            // plain restart (WAL retained, replay re-installs)
            // masked the loss. Persist the live catalog (the same
            // version) so the file becomes durable at apply time,
            // in WAL order; `persist_roles` is version-guarded by
            // `persisted_version`, so this is a no-op when the
            // file already holds this version. A strictly older
            // snapshot still installs and persists nothing: the
            // ahead-of-record live catalog is not this record's
            // to write.
            let live = self.roles_snapshot();
            if live.version == cat.version {
                self.persist_roles(&live)?;
            }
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
    pub(super) fn catalog_is_superuser(&self, user: &str) -> bool {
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
        // #513 round 2: per-role limits resolve into the store at
        // registration through the one resolver (the wire login
        // path then also seeds params, with startup precedence).
        self.resolve_role_limits_store(sid, user, &crate::sql::session_guc::ROLE_LIMIT_GUCS);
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
    pub(super) fn restore_session_guc(s: &mut SessionRole) {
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
        drop(sessions);
        // Round 2 (#513 review F1): FLOOR is the gateway's login
        // rebase — the target becomes the login user, so role
        // limits resolve for it through the one resolver. (Plain
        // SET SESSION AUTHORIZATION below deliberately does not:
        // PG keeps login boot values across switches.)
        self.resolve_role_limits_store(sid, target, &crate::sql::session_guc::ROLE_LIMIT_GUCS);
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
        let login_user = {
            let mut sessions = self.role_sessions.lock().unwrap_or_else(|p| p.into_inner());
            let login_user = sessions.get(&sid).map(|s| s.login_user.clone());
            if let Some(s) = sessions.get_mut(&sid) {
                s.session_user = s.login_user.clone();
                s.current_user = s.login_user.clone();
                s.cached_version = u64::MAX;
                Self::restore_login_guc(s);
                s.tx_role_snapshot = None;
                s.local_role_saved = None;
                s.savepoint_role_snapshots.clear();
            }
            login_user
        };
        // Round 2: DISCARD ALL re-resolves the login user's role
        // limits (PG: RESET ALL component restores boot values).
        if let Some(user) = login_user {
            self.resolve_role_limits_store(sid, &user, &crate::sql::session_guc::ROLE_LIMIT_GUCS);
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
    pub(super) fn note_local_role_change(&self, sid: u64) -> bool {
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

    /// Server-side COPY file gate (#595, PostgreSQL parity): besides
    /// the table privilege, `COPY FROM '<path>'` / `COPY TO '<path>'`
    /// require the session's *current* role to be a superuser —
    /// table access alone must not reach the server filesystem (read
    /// every file the server OS user can read, overwrite files in
    /// `--copy-dir`). The `COPY FROM STDIN` / `TO STDOUT` forms never
    /// call this; they stay governed by table privileges only.
    ///
    /// PostgreSQL also accepts membership in the predefined roles
    /// `pg_read_server_files` / `pg_write_server_files`; this catalog
    /// has no predefined roles (only user-created ones), so a
    /// user-created role of that name grants nothing here — superuser
    /// only. Checked against the live identity of the executing
    /// session (current role after any `SET ROLE` /
    /// `SET SESSION AUTHORIZATION`, gateway FLOOR included), at
    /// execution time, for both wire protocols.
    ///
    /// Unlike [`Self::require_superuser`] this does not consult
    /// `enforcement_active`: a *registered* wire session whose
    /// current user is not a superuser is refused even when the
    /// catalog is still empty (e.g. `--auth trust` login under a
    /// non-bootstrap name). The bootstrap user is a superuser by
    /// construction, and unregistered embedded callers (who own the
    /// process) keep bootstrap semantics.
    pub fn check_server_copy_file_privilege(&self, sid: u64, from: bool) -> Result<()> {
        self.check_server_path_privilege(
            sid,
            if from {
                "copy from a server file"
            } else {
                "copy to a server file"
            },
        )
    }

    /// Shared authority rule for every operation that reads or writes
    /// a server-side path (#620 class): the executing session's
    /// current role must be a superuser, judged on the node that
    /// executes it from the real client's identity — the live
    /// session identity after any `SET ROLE` /
    /// `SET SESSION AUTHORIZATION` (gateway FLOOR included), never
    /// the connection's startup login name (a gateway backend
    /// connection logs in as the bootstrap superuser for every
    /// client). `what` completes the message `must be superuser to
    /// {what}`. Same registered-session strictness as the COPY file
    /// gate above; unregistered embedded callers keep bootstrap
    /// semantics (they own the process).
    pub fn check_server_path_privilege(&self, sid: u64, what: &str) -> Result<()> {
        let ident = self.identity_for_session(sid);
        if !ident.registered || ident.superuser {
            return Ok(());
        }
        Err(permission_denied(format!("must be superuser to {what}")))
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

impl crate::Engine {
    /// Virtual catalog tables are sequence-free and readable by any
    /// login role; row-level masking in the catalog builders hides
    /// secrets from non-superusers. N3: match only the exact virtual
    /// catalog names (never a `pg_` prefix), and do not exempt a real
    /// user table or view that shadows such a name.
    pub(super) fn is_system_table(&self, name: &str) -> bool {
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

    pub(super) fn check_sql_tables_select(
        &self,
        ident: &IdentitySnapshot,
        sql: &str,
    ) -> Result<()> {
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
    pub(super) fn check_expr_subquery_privs(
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

    pub(super) fn check_returning(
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
}
