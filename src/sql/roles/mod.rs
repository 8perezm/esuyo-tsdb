//! Multi-user access control: roles, memberships, table/column
//! privileges, ownership, and per-session effective identity.
//!
//! Model (PostgreSQL semantics, deliberately a subset — see
//! <https://esuyo.com/tsdb/docs/run/users-and-privileges/>):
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

// ---------------------------------------------------------------------------
// Plan-level enforcement
// ---------------------------------------------------------------------------

use crate::sql::expr::Expr;

use crate::sql::plan::{LogicalPlan, QueryPlan, SelectPlan, SourcePlan};

thread_local! {
    static IDENTITY: std::cell::RefCell<Option<Arc<IdentitySnapshot>>> =
        const { std::cell::RefCell::new(None) };
}
mod auth;
mod catalog;
mod core;
mod engine_session;
mod grants;
mod identity;
mod privcheck;
mod stmt_parse;
mod stmt_roles;
#[cfg(feature = "server")]
pub use self::auth::cleartext_password_matches;
#[cfg(feature = "server")]
pub use self::auth::ct_eq;
pub use self::auth::format_verifier;
#[cfg(feature = "server")]
pub use self::auth::make_verifiers;
#[cfg(not(feature = "server"))]
pub use self::auth::make_verifiers;
#[cfg(feature = "server")]
pub use self::auth::md5_wire_response;
#[cfg(not(feature = "server"))]
pub use self::auth::md5_wire_response;
pub use self::auth::parse_verifier;
pub use self::auth::password_policy_problem;
#[cfg(feature = "server")]
pub use self::auth::saslprep_password;
pub use self::auth::validate_role_password;
use self::auth::verifiers_for_role_password;
#[cfg(feature = "server")]
pub use self::auth::verify_cleartext;
#[cfg(not(feature = "server"))]
pub use self::auth::verify_cleartext;
pub use self::auth::warn_if_weak_configured_password;
pub use self::auth::ScramParts;
pub(crate) use self::catalog::acl_privilege_letters;
use self::catalog::priv_bit;
pub(crate) use self::catalog::priv_name;
pub use self::catalog::RoleCatalog;
pub use self::catalog::RoleDef;
pub(crate) use self::catalog::RolesCommitState;
pub(crate) use self::catalog::RolesProposalGuard;
pub use self::catalog::SequenceDef;
use self::core::GrantorRec3;
use self::core::GrantorRec4;
use self::core::LEGACY_PUBLIC_GRANTEE;
pub use self::core::PRIV_ALL;
pub use self::core::PRIV_DELETE;
pub use self::core::PRIV_INSERT;
pub use self::core::PRIV_REFERENCES;
pub use self::core::PRIV_SELECT;
pub use self::core::PRIV_TRIGGER;
pub use self::core::PRIV_TRUNCATE;
pub use self::core::PRIV_UPDATE;
pub use self::core::PUBLIC_GRANTEE;
pub use self::core::PUBLIC_SCHEMA;
pub use self::core::ROLE_SCRAM_ITERATIONS;
pub use self::core::SCHEMA_PRIV_ALL;
pub use self::core::SCHEMA_PRIV_CREATE;
pub use self::core::SCHEMA_PRIV_USAGE;
pub use self::core::SEQ_PRIV_SELECT;
pub use self::core::SEQ_PRIV_UPDATE;
pub use self::core::SEQ_PRIV_USAGE;
pub use self::identity::clear_identity_snapshot;
use self::identity::create_dir_all_private;
pub use self::identity::current_identity;
pub use self::identity::default_identity;
pub(crate) use self::identity::denied_table;
pub use self::identity::enter_identity;
pub(crate) use self::identity::enter_identity_arc;
pub use self::identity::identity_snapshot;
pub(crate) use self::identity::must_be_owner;
use self::identity::permission_denied;
use self::identity::role_type_identity;
pub use self::identity::IdentitySnapshot;
pub(crate) use self::identity::SavedRoleIdentity;
pub use self::identity::SessionRole;
use self::privcheck::collect_column_refs;
use self::privcheck::collect_source_tables;
use self::privcheck::collect_subqueries;
use self::privcheck::priv_collect;
use self::privcheck::SYSTEM_TABLES;
pub use self::stmt_parse::extract_from_tables;
use self::stmt_parse::first_two_words;
pub(crate) use self::stmt_parse::is_role_statement_sql;
use self::stmt_parse::lex;
use self::stmt_parse::parse_timestamp_literal;
pub(crate) use self::stmt_parse::session_authorization_form;
use self::stmt_parse::set_local_role_sql;
use self::stmt_parse::valid_role_name;
use self::stmt_parse::Cursor;
pub(crate) use self::stmt_parse::SsaForm;
use self::stmt_parse::Tok;
use self::stmt_roles::command;
use self::stmt_roles::parse_error;
