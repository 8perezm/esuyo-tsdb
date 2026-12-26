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
pub(super) const LEGACY_PUBLIC_GRANTEE: &str = "__esuyo_public__";

/// `(key…, (bits, grant_option))` snapshots used by rename walks.
pub(super) type GrantorRec3 = ((String, String, String), (u8, bool));
pub(super) type GrantorRec4 = ((String, String, String, String), (u8, bool));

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

/// SCRAM iteration count for new verifiers (matches the wire default).
pub const ROLE_SCRAM_ITERATIONS: usize = 4096;
