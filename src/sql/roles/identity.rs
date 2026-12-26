use super::*;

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

pub(super) fn permission_denied(msg: impl Into<String>) -> Error {
    Error::PermissionDenied(msg.into())
}

/// Canonical overload-identity type name for the small type-name
/// grammar accepted by `GRANT ... ON FUNCTION f(types)` (matches
/// `udf::identity_type_name` spellings).
pub(super) fn role_type_identity(raw: &str) -> Option<String> {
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
pub(super) fn create_dir_all_private(path: &std::path::Path) -> std::io::Result<()> {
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
