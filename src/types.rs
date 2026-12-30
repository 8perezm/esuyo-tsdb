//! Core value types, column types, dates, schemas and ingest batches.
//!
//! Nulls follow q-style sentinels:
//!
//! | Type      | Null sentinel        |
//! |-----------|----------------------|
//! | `Bool`    | `2` (NULL; 0=false, 1=true) |
//! | `Short`   | [`SHORT_NULL`] (`i16::MIN`) |
//! | `Int`     | [`INT_NULL`] (`i32::MIN`) |
//! | `Long`    | [`LONG_NULL`] (`i64::MIN`, q's `0N`) |
//! | `Real`    | [`REAL_NULL`] (canonical NaN `f32`; any NaN reads as NULL) |
//! | `Float`   | [`FLOAT_NULL`] (`f64::NAN`, q's `0n`) |
//! | `Symbol`  | [`SYMBOL_NULL`] (`u32::MAX` index) |
//! | `Timestamp` | [`TIMESTAMP_NULL`] (`i64::MIN`, nanoseconds since the Unix epoch) |
//! | `Numeric` (p≤18) | [`NUMERIC8_NULL`] (`i64::MIN` coefficient) |
//! | `Numeric` (p≤38) | [`NUMERIC16_NULL`] (`i128::MIN` coefficient) |
//! | `Uuid`/`Guid` | [`UUID_NULL`] (the all-zero GUID, kdb+'s null GUID) |
//!
//! Writing a type's minimum *value* is an error (`22003`) on every
//! value-bearing write path (design §5.1, settled 13 Dec 2026): the
//! sentinel is written only for an actual NULL. Layers that carry
//! already-materialised rows (batch/WAL/mem vectors) encode NULL as
//! the sentinel itself, as before.

use std::collections::HashSet;
use std::fmt;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::error::{Error, Result};

/// Null sentinel for `Long` columns (q's `0N`).
pub const LONG_NULL: i64 = i64::MIN;
/// Null sentinel for `Timestamp` columns (nanoseconds since the Unix epoch).
pub const TIMESTAMP_NULL: i64 = i64::MIN;
/// Null sentinel for `Symbol` columns: an index that is never assigned.
pub const SYMBOL_NULL: u32 = u32::MAX;
/// Null sentinel for `Float` columns (q's `0n`).
pub const FLOAT_NULL: f64 = f64::NAN;
/// Bit pattern of [`FLOAT_NULL`] (canonical quiet NaN). Executor
/// relation columns (`RelCol::Float`) use exactly this pattern for
/// NULL and an escaped payload for a *computed* NaN, so only the
/// canonical pattern reads as NULL there (see
/// the FLOAT-NULL-VS-NAN design notes).
pub const FLOAT_NULL_BITS: u64 = 0x7ff8_0000_0000_0000;
/// Null sentinel for `Short` columns (`i16::MIN`).
pub const SHORT_NULL: i16 = i16::MIN;
/// Null sentinel for `Int` columns (`i32::MIN`).
pub const INT_NULL: i32 = i32::MIN;
/// Null sentinel for fixed-tier `Numeric` (precision ≤ 18) columns:
/// the `i64::MIN` coefficient (unreachable by the §5.3 invariant
/// `|coeff| < 10^18`).
pub const NUMERIC8_NULL: i64 = i64::MIN;
/// Null sentinel for fixed-tier `Numeric` (19..=38) columns: the
/// `i128::MIN` coefficient (unreachable since `|coeff| < 10^38`).
pub const NUMERIC16_NULL: i128 = i128::MIN;
/// Null sentinel for `Uuid` columns: the all-zero GUID, matching kdb+.
/// PostgreSQL treats all-zero as an ordinary UUID value; this engine
/// reserves it for NULL and rejects it on value-bearing writes (see
/// <https://tsdb.esuyo.com/docs/model/data-types/>).
pub const UUID_NULL: crate::uuid::Uuid = crate::uuid::Uuid::from_bytes([0u8; 16]);

/// Storage byte for a NULL boolean. `0`/`1` are false/true; `2` is NULL.
/// Mirrors the other typed NULL sentinels (SHORT_NULL, LONG_NULL, ...).
pub const BOOL_NULL: u8 = 2;

/// Decode one stored boolean byte, mapping the NULL sentinel to `None`.
#[inline]
pub fn bool_from_stored(v: u8) -> Option<bool> {
    match v {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    }
}

/// Encode an optional boolean into its storage byte.
#[inline]
pub fn bool_to_stored(v: Option<bool>) -> u8 {
    match v {
        Some(false) => 0,
        Some(true) => 1,
        None => BOOL_NULL,
    }
}
/// Suffix separating a variable numeric column's blob file from its
/// offsets file. `~` cannot appear in a validated column name, so no
/// column file can collide with a generated blob name (design §5.4).
pub const VAR_BLOB_SUFFIX: &str = "~var";

/// Filesystem NAME_MAX: the longest single path component (bytes)
/// the filesystem accepts.
pub const NAME_MAX_LEN: usize = 255;

/// Longest overhead any derived file name adds around an encoded
/// stem (issue #581). A legal stem is not the whole story: the
/// engine derives further file names from it — segment files
/// (`.seg-<txid>--<stem>`, plus `~var` for a variable blob),
/// var-merge markers (`.varmerge-<txid>--<stem>.redo`), compressed
/// containers (temp `<stem>.cz-tmp-<pid>-<nonce>`), table durable
/// records (`<stem>.durable.tmp-<pid>-<counter>`), recovery
/// quarantine files (`<stem>~var.quarantine-<pid>-<stamp>`), index
/// and schema sidecars (`.gidx.tmp`, `.parted.tmp`, `.sidx.tmp`,
/// `.primarykey.tmp`, `.cluster.alter-tmp`, `.tid`/`.tdict`/`.tgi`,
/// `.cz`), DROP markers and trash generations (`.drop-<stem>`,
/// `.drop-<stem>.tmp`, `.drop-trash-<stem>-<pid>-<counter>`; these
/// used to hex-encode the name at 2x expansion — #581 round 2 —
/// and now use the bounded stem, 44 bytes overhead at type
/// maxima), constraint sidecars (`.constraints.tmp`), var-merge
/// offset staging (`.varmerge-<txid>--<stem>`), alter rollback
/// staging (`<stem>.cluster.rollback-tmp`), and repair staging
/// (`.repair-<stem>.tmp`). Dynamic
/// numbers are bounded by their types: txid / nonce / counters are
/// `u64` (at most 20 decimal digits), a pid is `u32` (at most 10),
/// and the quarantine stamp is epoch milliseconds (at most 20
/// digits in the `u64` millisecond range). The widest case is the
/// quarantine file of a variable blob:
///
/// `~var` (4) + `.quarantine-` (12) + pid (10) + `-` (1) +
/// stamp (20) = 47 bytes.
pub const MAX_DERIVED_NAME_OVERHEAD: usize = 47;

/// Maximum byte length of an encoded file stem: NAME_MAX minus the
/// longest derived-name overhead above, so EVERY file name derived
/// from the stem fits NAME_MAX. Names whose escaped stem exceeds
/// this are rejected at DDL time ([`validate_name`]) with a clear
/// SQL error instead of an IO failure part-way through a later
/// create / alter / seal / compress / index / recovery operation.
pub const MAX_FILE_STEM_LEN: usize = NAME_MAX_LEN - MAX_DERIVED_NAME_OVERHEAD;

/// An encoded on-disk file stem for a SQL identifier (column, index,
/// or table descriptor stem), and the on-disk *file name* type used
/// by the manifest and `.checksums` records: typed APIs (path
/// building, sidecar/manifest lookups keyed by `FileStem`) reject a
/// raw logical `String` at compile time, so a logical-vs-encoded
/// mix-up cannot silently address the wrong file (issues
/// #565/#566/#569–#577). There is deliberately no `Deref<str>` and
/// no `PartialEq<str/String>`: crossing to text requires the
/// explicit `as_str()`/`into_string()`/`Display` seams.
///
/// Encoding ([`FileStem::from_identifier`]): `.`→`%2E`, `%`→`%25`,
/// `/`→`%2F`, `\`→`%5C`. Validated names allow only
/// `[A-Za-z0-9_.-]`, so the escape introducer `%` can never appear
/// unescaped, the mapping is injective, and an encoded stem NEVER
/// contains `.`. Derived files append a dotted suffix to the stem
/// (`.gidx`, `.parted`, `.sidx`, `.tid`, `.tdict`, `.tgi`, `.cz`,
/// `~var` blobs, `.tmp` staging), so a derived name can never equal
/// a column file name. Names without `.`/`%` map to themselves.
/// [`validate_name`] bounds the escaped stem to
/// [`MAX_FILE_STEM_LEN`], leaving room for the widest derived name
/// ([`MAX_DERIVED_NAME_OVERHEAD`], issue #581).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FileStem(String);

impl FileStem {
    /// Encode a logical identifier (column/index/table name) into
    /// its on-disk file stem.
    pub fn from_identifier(name: &str) -> Self {
        // Fast path: undotted names (the overwhelming common case)
        // need no escaping — one scan, one allocation.
        if !name
            .bytes()
            .any(|b| matches!(b, b'%' | b'.' | b'/' | b'\\'))
        {
            return FileStem(name.to_string());
        }
        let mut out = String::with_capacity(name.len() + 8);
        for ch in name.chars() {
            match ch {
                '%' => out.push_str("%25"),
                '.' => out.push_str("%2E"),
                '/' => out.push_str("%2F"),
                '\\' => out.push_str("%5C"),
                _ => out.push(ch),
            }
        }
        FileStem(out)
    }

    /// Wrap a file name read back from disk or a manifest, which is
    /// already an encoded stem (or an encoded derived name such as a
    /// `~var` blob). The caller asserts prior encoding; this is the
    /// only unchecked constructor, crate-private so external callers
    /// cannot forge a stem from a logical name.
    pub(crate) fn from_encoded(name: &str) -> Self {
        FileStem(name.to_string())
    }

    /// The encoded stem text.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Byte length of the encoded stem text.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the encoded stem text is empty.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Consume into the encoded stem text.
    pub fn into_string(self) -> String {
        self.0
    }

    /// `dir/<stem>` — the one sanctioned join for identifier files.
    pub fn path_in(&self, dir: &Path) -> PathBuf {
        dir.join(&self.0)
    }

    /// Encoded stem plus a derived suffix (`.tid`, `.cz`, `~var`, …).
    pub fn with_suffix(&self, suffix: &str) -> String {
        let mut out = String::with_capacity(self.0.len() + suffix.len());
        out.push_str(&self.0);
        out.push_str(suffix);
        out
    }

    /// The `~var` blob file name for this stem.
    pub fn var_blob_name(&self) -> String {
        self.with_suffix(VAR_BLOB_SUFFIX)
    }
}

impl AsRef<str> for FileStem {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl AsRef<Path> for FileStem {
    fn as_ref(&self) -> &Path {
        Path::new(&self.0)
    }
}

impl fmt::Display for FileStem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<FileStem> for String {
    fn from(stem: FileStem) -> String {
        stem.0
    }
}

impl From<&FileStem> for String {
    fn from(stem: &FileStem) -> String {
        stem.0.clone()
    }
}

/// The encoded file stem for an identifier (column, index, or table
/// descriptor stem such as `<table>.cluster`): the single mapping
/// from a SQL identifier to its on-disk stem, used by every path
/// that turns an identifier into a file name. See [`FileStem`].
pub fn column_file_name(column: &str) -> FileStem {
    FileStem::from_identifier(column)
}

/// Name of the blob file for a variable numeric column stem. The
/// offsets file is named by [`column_file_name`]; the blob adds
/// [`VAR_BLOB_SUFFIX`] to that encoded stem. Callers holding a full
/// path use [`var_blob_path`] instead.
pub fn var_blob_file_name(stem: &FileStem) -> String {
    stem.var_blob_name()
}

/// The blob path for a full offsets-file path (appends
/// [`VAR_BLOB_SUFFIX`] to the path text).
pub fn var_blob_path(path: &Path) -> PathBuf {
    let mut os = path.as_os_str().to_owned();
    os.push(VAR_BLOB_SUFFIX);
    PathBuf::from(os)
}

/// One on-disk column file of a schema: its logical column name, its
/// encoded file name, and whether it is the `~var` blob half of a
/// variable-numeric pair. This is the single "files of a schema"
/// enumeration every consumer (sidecar lists, manifest capture and
/// verification, boot-seed, backup evidence, repair) derives from,
/// so the logical↔encoded mapping exists in exactly one place
/// (#576/#577).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnFile {
    /// Logical column name (schema-facing identity).
    pub logical: String,
    /// On-disk file name (encoded stem, or encoded stem + `~var`).
    pub file: FileStem,
    /// True only for the `~var` blob half of a variable pair.
    pub blob: bool,
}

/// Every column file of `schema`, in schema order: one entry per
/// column, plus a second (`blob`) entry immediately after the
/// offsets entry of each variable-numeric column.
pub fn column_files(schema: &[ColumnDef]) -> Vec<ColumnFile> {
    let mut out = Vec::with_capacity(schema.len());
    for def in schema {
        let stem = column_file_name(&def.name);
        if def.is_var_blob_storage() {
            out.push(ColumnFile {
                logical: def.name.clone(),
                file: stem.clone(),
                blob: false,
            });
            out.push(ColumnFile {
                logical: def.name.clone(),
                file: FileStem::from_encoded(&stem.var_blob_name()),
                blob: true,
            });
        } else {
            out.push(ColumnFile {
                logical: def.name.clone(),
                file: stem,
                blob: false,
            });
        }
    }
    out
}

/// Inverse of the [`FileStem::from_identifier`] escaping: decode an
/// encoded stem back to the logical identifier (`%2E`→`.`, `%25`→`%`,
/// `%2F`→`/`, `%5C`→`\`). Unknown `%` sequences pass through
/// verbatim. Used where an on-disk name must be matched against
/// logical names (orphan descriptor discovery, #577-adjacent).
pub(crate) fn decode_file_stem(stem: &str) -> String {
    let mut out = String::with_capacity(stem.len());
    let mut chars = stem.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '%' {
            let hi = chars.next();
            let lo = chars.next();
            match (hi, lo) {
                (Some('2'), Some('5')) => out.push('%'),
                (Some('2'), Some('E')) => out.push('.'),
                (Some('2'), Some('F')) => out.push('/'),
                (Some('5'), Some('C')) => out.push('\\'),
                (h, l) => {
                    out.push('%');
                    if let Some(h) = h {
                        out.push(h);
                    }
                    if let Some(l) = l {
                        out.push(l);
                    }
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}
/// Canonical NaN bit pattern written for `Real` NULLs.
pub const REAL_NULL_BITS: u32 = 0x7fc0_0000;
/// Null sentinel for `Real` columns (canonical NaN; any NaN bit
/// pattern on read is NULL).
pub const REAL_NULL: f32 = f32::from_bits(REAL_NULL_BITS);

/// Range-check a value destined for a `Short` column on a
/// value-bearing write path (INSERT/COPY/casts into a column):
/// out-of-range values and the NULL sentinel itself are errors
/// (`22003`, "smallint out of range"), never a silent NULL
/// (design §5.1). NULL inputs never reach here — they take the
/// sentinel arm at the call site.
pub(crate) fn checked_short(n: i64) -> Result<i16> {
    if n <= i16::MIN as i64 || n > i16::MAX as i64 {
        return Err(Error::Overflow("smallint out of range".to_string()));
    }
    Ok(n as i16)
}

/// [`checked_short`] for `Int` columns ("integer out of range").
pub(crate) fn checked_int(n: i64) -> Result<i32> {
    if n <= i32::MIN as i64 || n > i32::MAX as i64 {
        return Err(Error::Overflow("integer out of range".to_string()));
    }
    Ok(n as i32)
}

/// [`checked_short`] for `Long` columns ("bigint out of range"):
/// the only rejected `i64` value is the [`LONG_NULL`] sentinel.
pub(crate) fn checked_long(n: i64) -> Result<i64> {
    if n == LONG_NULL {
        return Err(Error::Overflow("bigint out of range".to_string()));
    }
    Ok(n)
}

/// The column types stored by the engine. Every type except the
/// variable numeric tier (task N6) is fixed-width, so a column is a
/// flat little-endian file with no header. The on-disk width of a
/// column is a property of its *definition* (the numeric tier
/// depends on the typmod), see [`ColumnDef::width`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ColumnType {
    /// One byte, 0 or 1. No null value.
    Bool,
    /// 2-byte signed integer (`smallint`); [`SHORT_NULL`] is null.
    Short,
    /// 4-byte signed integer (`integer`); [`INT_NULL`] is null.
    Int,
    /// 8-byte signed integer (`bigint`, canonical token `long`).
    Long,
    /// 4-byte IEEE-754 single precision (`real`); NaN is null.
    Real,
    /// 8-byte IEEE-754 double (`double precision`, canonical token
    /// `float`).
    Float,
    /// 4-byte index into the shared symbol dictionary ([`crate::SymbolDictionary`]).
    Symbol,
    /// 8-byte signed integer, nanoseconds since the Unix epoch.
    Timestamp,
    /// Arbitrary-precision decimal (`numeric`/`decimal`). The fixed
    /// tiers (precision ≤ 38) store a bare scaled coefficient;
    /// tiers above 38 digits and unconstrained columns use the
    /// variable offset-pair layout (task N6) and have no fixed
    /// width. Storage/SQL support lands in tasks N3/N6; until then
    /// only the schema representation (typmod) is plumbed.
    Numeric,
    /// 16-byte UUID/GUID (PostgreSQL `uuid`, OID 2950). The
    /// all-zero GUID ([`UUID_NULL`]) is the NULL sentinel; writing it
    /// as a value is a `22003` error.
    Uuid,
}

/// PostgreSQL typmod encoding for `numeric(p,s)`:
/// `((p << 16) | (s as u16 as i32)) + 4`; `-1` means unconstrained.
pub const NUMERIC_UNCONSTRAINED: i32 = -1;

/// Typmod marker on a TIMESTAMP storage column that is a SQL `DATE`.
/// The physical bytes are unchanged (8-byte UTC-midnight nanoseconds), so
/// every storage path keeps working; the marker only makes the SQL type
/// distinguishable in `.schema` files and catalogs. Older builds reject
/// the `date` column token and refuse the directory rather than misread
/// a DATE as a TIMESTAMP.
pub const DATE_TYPMOD: i32 = -1_082;

/// Typmod marker on a TIMESTAMP storage column that is a SQL `TIME`
/// (time of day). Same scheme as [`DATE_TYPMOD`]: the physical bytes
/// are 8-byte nanoseconds since midnight UTC (range 0..86_400e9), so
/// every storage path keeps working; the distinct `time` schema token
/// makes older builds refuse the directory rather than misread a
/// TIME as a TIMESTAMP.
pub const TIME_TYPMOD: i32 = -1_083;

/// Typmod marker on a TIMESTAMP storage column that is a SQL
/// `TIMESTAMPTZ` (timestamp with time zone). The physical bytes are
/// the usual UTC epoch nanoseconds (the instant); only the SQL type
/// (display in the session zone, OID 1184) differs.
pub const TIMESTAMPTZ_TYPMOD: i32 = -1_184;

/// Declared SQL type markers for columns physically stored as
/// [`ColumnType::Symbol`].  The engine dictionary-encodes every string
/// column, but PostgreSQL clients read `pg_attribute.atttypid` /
/// `atttypmod` and the wire RowDescription to distinguish TEXT, VARCHAR(n),
/// CHAR(n), JSON, JSONB, NAME and array columns.  Keeping the declared
/// type in `ColumnDef.typmod` preserves the storage layout while making
/// the catalog faithful.
pub const SYMBOL_TEXT_TYPMOD: i32 = -2_000_001;
pub const SYMBOL_VARCHAR_TYPMOD: i32 = -2_000_002;
pub const SYMBOL_BPCHAR_TYPMOD: i32 = -2_000_003;
pub const SYMBOL_JSON_TYPMOD: i32 = -2_000_004;
pub const SYMBOL_JSONB_TYPMOD: i32 = -2_000_005;
pub const SYMBOL_NAME_TYPMOD: i32 = -2_000_006;
pub const SYMBOL_INT2VECTOR_TYPMOD: i32 = -2_000_007;
pub const SYMBOL_OIDVECTOR_TYPMOD: i32 = -2_000_008;
pub const SYMBOL_INT2ARRAY_TYPMOD: i32 = -2_000_009;

const SYMBOL_VARCHAR_LEN_BASE: i32 = -2_100_000;
const SYMBOL_BPCHAR_LEN_BASE: i32 = -2_200_000;
const SYMBOL_ARRAY_OID_BASE: i32 = -3_000_000;
const MAX_DECLARED_LEN: i32 = 100_000;

/// Reverse of [`ColumnDef::pg_type_typmod`] for Symbol-backed columns.
pub fn symbol_typmod_from_pg(oid: u32, tm: i32) -> i32 {
    match oid {
        25 => SYMBOL_TEXT_TYPMOD,
        114 => SYMBOL_JSON_TYPMOD,
        3802 => SYMBOL_JSONB_TYPMOD,
        19 => SYMBOL_NAME_TYPMOD,
        22 => SYMBOL_INT2VECTOR_TYPMOD,
        30 => SYMBOL_OIDVECTOR_TYPMOD,
        1042 => {
            if tm >= 4 {
                symbol_bpchar_typmod((tm - 4) as u32)
            } else {
                SYMBOL_BPCHAR_TYPMOD
            }
        }
        1043 => {
            if tm >= 4 {
                symbol_varchar_typmod((tm - 4) as u32)
            } else {
                SYMBOL_VARCHAR_TYPMOD
            }
        }
        1005 => SYMBOL_INT2ARRAY_TYPMOD,
        other => symbol_array_typmod(other),
    }
}

/// Typmod marker for a declared `VARCHAR(n)` column (stored as Symbol).
pub fn symbol_varchar_typmod(len: u32) -> i32 {
    SYMBOL_VARCHAR_LEN_BASE - len as i32
}

/// Typmod marker for a declared `CHAR(n)`/`BPCHAR(n)` column.
pub fn symbol_bpchar_typmod(len: u32) -> i32 {
    SYMBOL_BPCHAR_LEN_BASE - len as i32
}

/// Typmod marker for a declared array column, carrying its PostgreSQL
/// array type OID (e.g. 1009 for `text[]`, 1016 for `bigint[]`).
pub fn symbol_array_typmod(oid: u32) -> i32 {
    SYMBOL_ARRAY_OID_BASE - oid as i32
}

/// Decoded declared type of a Symbol-backed column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeclaredSymbolType {
    Legacy,
    Text,
    Varchar(Option<u32>),
    Bpchar(u32),
    Json,
    Jsonb,
    Name,
    Int2Vector,
    OidVector,
    Int2Array,
    Array(u32),
}

/// Decode a `ColumnDef.typmod` on a Symbol column.
pub fn decode_symbol_typmod(typmod: i32) -> DeclaredSymbolType {
    match typmod {
        SYMBOL_TEXT_TYPMOD => return DeclaredSymbolType::Text,
        SYMBOL_VARCHAR_TYPMOD => return DeclaredSymbolType::Varchar(None),
        SYMBOL_BPCHAR_TYPMOD => return DeclaredSymbolType::Bpchar(1),
        SYMBOL_JSON_TYPMOD => return DeclaredSymbolType::Json,
        SYMBOL_JSONB_TYPMOD => return DeclaredSymbolType::Jsonb,
        SYMBOL_NAME_TYPMOD => return DeclaredSymbolType::Name,
        SYMBOL_INT2VECTOR_TYPMOD => return DeclaredSymbolType::Int2Vector,
        SYMBOL_OIDVECTOR_TYPMOD => return DeclaredSymbolType::OidVector,
        SYMBOL_INT2ARRAY_TYPMOD => return DeclaredSymbolType::Int2Array,
        _ => {}
    }
    if (SYMBOL_ARRAY_OID_BASE - 1_000_000..SYMBOL_ARRAY_OID_BASE).contains(&typmod) {
        return DeclaredSymbolType::Array((SYMBOL_ARRAY_OID_BASE - typmod) as u32);
    }
    if (SYMBOL_BPCHAR_LEN_BASE - MAX_DECLARED_LEN..SYMBOL_BPCHAR_LEN_BASE).contains(&typmod) {
        return DeclaredSymbolType::Bpchar((SYMBOL_BPCHAR_LEN_BASE - typmod) as u32);
    }
    if (SYMBOL_VARCHAR_LEN_BASE - MAX_DECLARED_LEN..SYMBOL_VARCHAR_LEN_BASE).contains(&typmod) {
        return DeclaredSymbolType::Varchar(Some((SYMBOL_VARCHAR_LEN_BASE - typmod) as u32));
    }
    DeclaredSymbolType::Legacy
}

/// Whether a typmod is a valid Symbol declared-type marker.
pub fn is_valid_symbol_typmod(typmod: i32) -> bool {
    typmod == NUMERIC_UNCONSTRAINED || decode_symbol_typmod(typmod) != DeclaredSymbolType::Legacy
}

/// PostgreSQL type OID / typmod for a declared array OID derived from a
/// base PostgreSQL type name. Used by `.schema` parsing.
pub fn array_oid_for_elem_oid(elem: u32) -> Option<u32> {
    Some(match elem {
        16 => 1000,
        21 => 1005,
        23 => 1007,
        20 => 1016,
        700 => 1021,
        701 => 1022,
        25 | 1043 | 1042 | 19 => 1009,
        1700 => 1231,
        1082 => 1182,
        1083 => 1183,
        1114 => 1115,
        1184 => 1185,
        1186 => 1187,
        1266 => 1270,
        2950 => 2951,
        114 => 199,
        3802 => 3807,
        _ => return None,
    })
}

/// PostgreSQL element type OID for a common scalar type name; used for
/// parsing `.schema` array tokens.
fn scalar_oid_by_name(head: &str) -> Option<u32> {
    Some(match head {
        "bool" | "boolean" => 16,
        "smallint" | "int2" => 21,
        "integer" | "int" | "int4" => 23,
        "bigint" | "long" | "int8" => 20,
        "real" | "float4" => 700,
        "double precision" | "double" | "float" | "float8" => 701,
        "text" => 25,
        "varchar" | "character varying" => 1043,
        "bpchar" | "char" | "character" => 1042,
        "name" => 19,
        "json" => 114,
        "jsonb" => 3802,
        "numeric" | "decimal" => 1700,
        "date" => 1082,
        "time" => 1083,
        "timestamp" => 1114,
        "timestamptz" => 1184,
        "interval" => 1186,
        "uuid" => 2950,
        "oid" => 26,
        _ => return None,
    })
}

/// Canonical PostgreSQL element type name for a common array type OID.
pub fn pg_array_elem_name(array_oid: u32) -> Option<&'static str> {
    Some(match array_oid {
        1000 => "boolean",
        1005 => "smallint",
        1007 => "integer",
        1016 => "bigint",
        1021 => "real",
        1022 => "double precision",
        1009 => "text",
        1014 => "character",
        1015 => "character varying",
        1231 => "numeric",
        1182 => "date",
        1183 => "time without time zone",
        1115 => "timestamp without time zone",
        1185 => "timestamp with time zone",
        1187 => "interval",
        1270 => "time with time zone",
        2951 => "uuid",
        199 => "json",
        3807 => "jsonb",
        1028 => "oid",
        1003 => "name",
        _ => return None,
    })
}

/// Canonical `.schema` token for a declared Symbol type marker.
fn symbol_typmod_token(kind: DeclaredSymbolType) -> Option<String> {
    Some(match kind {
        DeclaredSymbolType::Legacy => return None,
        DeclaredSymbolType::Text => "text".to_string(),
        DeclaredSymbolType::Varchar(None) => "varchar".to_string(),
        DeclaredSymbolType::Varchar(Some(n)) => format!("varchar({n})"),
        DeclaredSymbolType::Bpchar(n) => format!("char({n})"),
        DeclaredSymbolType::Json => "json".to_string(),
        DeclaredSymbolType::Jsonb => "jsonb".to_string(),
        DeclaredSymbolType::Name => "name".to_string(),
        DeclaredSymbolType::Int2Vector => "int2vector".to_string(),
        DeclaredSymbolType::OidVector => "oidvector".to_string(),
        DeclaredSymbolType::Int2Array => "int2[]".to_string(),
        DeclaredSymbolType::Array(oid) => {
            let base = match oid {
                1000 => "bool",
                1005 => "int2",
                1007 => "integer",
                1016 => "bigint",
                1021 => "real",
                1022 => "double precision",
                1009 => "text",
                1014 => "char",
                1015 => "varchar",
                1231 => "numeric",
                1182 => "date",
                1183 => "time",
                1115 => "timestamp",
                1185 => "timestamptz",
                1187 => "interval",
                1270 => "timetz",
                2951 => "uuid",
                199 => "json",
                3807 => "jsonb",
                other => return Some(format!("_oid_{other}")),
            };
            format!("{base}[]")
        }
    })
}

/// Encode a `numeric(p,s)` typmod the PostgreSQL way. Callers must
/// have validated `p` in `1..=1000` and `s` in `-1000..=1000`
/// (see [`validate_numeric_typmod`]).
pub fn encode_numeric_typmod(precision: u16, scale: i16) -> i32 {
    (((precision as i32) << 16) | ((scale as u16) as i32)) + 4
}

/// Decode the precision of a `numeric(p,s)` typmod; `None` for an
/// unconstrained (`-1`) or malformed typmod.
pub fn numeric_precision(typmod: i32) -> Option<u16> {
    if typmod < 0 {
        return None;
    }
    let v = typmod.checked_sub(4)?;
    let p = (v >> 16) as u16;
    (p != 0).then_some(p)
}

/// Decode the scale of a `numeric(p,s)` typmod (`0` when
/// unconstrained or malformed).
pub fn numeric_scale(typmod: i32) -> i16 {
    if typmod < 0 {
        return 0;
    }
    match typmod.checked_sub(4) {
        Some(v) => (v as u16) as i16,
        None => 0,
    }
}

/// Whether `(precision, scale)` is a legal explicit `numeric`
/// typmod (PostgreSQL: precision 1–1000, scale −1000–1000).
pub fn validate_numeric_typmod(precision: u16, scale: i16) -> bool {
    (1..=1000).contains(&precision) && (-1000..=1000).contains(&scale)
}

/// Parse the parenthesised parameter list of a `numeric` schema
/// token — `""` (unconstrained), `"(p)"`, or `"(p,s)"` — into its
/// typmod. Malformed or out-of-range parameters are
/// [`Error::InvalidColumnType`].
fn parse_numeric_params(params: &str) -> Result<i32> {
    let bad = || Error::InvalidColumnType(format!("numeric{params}"));
    let inner = params.trim();
    if inner.is_empty() {
        return Ok(NUMERIC_UNCONSTRAINED);
    }
    let inner = inner
        .strip_prefix('(')
        .and_then(|s| s.strip_suffix(')'))
        .ok_or_else(bad)?;
    let mut parts = inner.split(',');
    let p: i64 = parts
        .next()
        .ok_or_else(bad)?
        .trim()
        .parse()
        .map_err(|_| bad())?;
    let s: i64 = match parts.next() {
        Some(part) => part.trim().parse().map_err(|_| bad())?,
        None => 0,
    };
    if parts.next().is_some() {
        return Err(bad());
    }
    let (Ok(p), Ok(s)) = (u16::try_from(p), i16::try_from(s)) else {
        return Err(bad());
    };
    if !validate_numeric_typmod(p, s) {
        return Err(bad());
    }
    Ok(encode_numeric_typmod(p, s))
}

impl ColumnType {
    /// Canonical lowercase name used in `.schema` files. Existing
    /// spellings for the int8/float8 types (`long`/`float`) are kept
    /// canonical so existing data directories are never rewritten
    /// merely to rename a type (design decision D10); new types use
    /// their PostgreSQL names.
    pub fn as_str(self) -> &'static str {
        match self {
            ColumnType::Bool => "bool",
            ColumnType::Short => "smallint",
            ColumnType::Int => "integer",
            ColumnType::Long => "long",
            ColumnType::Real => "real",
            ColumnType::Float => "float",
            ColumnType::Symbol => "symbol",
            ColumnType::Timestamp => "timestamp",
            ColumnType::Numeric => "numeric",
            // Canonical spelling; `guid` is accepted at parse time as
            // an alias but always normalised to `uuid` on disk so
            // existing data directories never need rewriting.
            ColumnType::Uuid => "uuid",
        }
    }

    /// Parse a canonical type name as written in a `.schema` file.
    /// A `numeric(p,s)` token parses as [`ColumnType::Numeric`]
    /// with its typmod discarded; use
    /// [`ColumnType::parse_with_typmod`] where the typmod matters.
    pub fn parse(s: &str) -> Result<Self> {
        Ok(Self::parse_with_typmod(s)?.0)
    }

    /// Parse a canonical `.schema` type token plus its typmod:
    /// `(Bool|Short|Int|Long|Real|Float|Symbol|Timestamp, -1)` for
    /// the fixed-width types, and `(Numeric, typmod)` for
    /// `numeric`, `numeric(p)`, `numeric(p,s)`.
    pub fn parse_with_typmod(s: &str) -> Result<(Self, i32)> {
        let s = s.trim();
        let (head, params) = match s.find('(') {
            Some(i) => (s[..i].trim(), s[i..].trim()),
            None => (s, ""),
        };
        // Declared array tokens (`.schema` text form of Symbol-backed arrays).
        if let Some(base) = s.strip_suffix("[]") {
            let base = base.trim();
            let (bhead, bparams) = match base.find('(') {
                Some(i) => (base[..i].trim(), base[i..].trim()),
                None => (base, ""),
            };
            if !bparams.is_empty() {
                return Err(Error::InvalidColumnType(s.to_string()));
            }
            if bhead.eq_ignore_ascii_case("int2vector") {
                return Ok((ColumnType::Symbol, SYMBOL_INT2ARRAY_TYPMOD));
            }
            if let Some(elem) = scalar_oid_by_name(&bhead.to_ascii_lowercase()) {
                if let Some(array_oid) = array_oid_for_elem_oid(elem) {
                    return Ok((ColumnType::Symbol, symbol_array_typmod(array_oid)));
                }
            }
            if let Some(oid) = bhead.to_ascii_lowercase().strip_prefix("_oid_") {
                if let Ok(oid) = oid.parse::<u32>() {
                    return Ok((ColumnType::Symbol, symbol_array_typmod(oid)));
                }
            }
            return Err(Error::InvalidColumnType(s.to_string()));
        }
        let lower_head = head.to_ascii_lowercase();
        match lower_head.as_str() {
            "numeric" => Ok((ColumnType::Numeric, parse_numeric_params(params)?)),
            "date" if params.is_empty() => Ok((ColumnType::Timestamp, DATE_TYPMOD)),
            "time" if params.is_empty() => Ok((ColumnType::Timestamp, TIME_TYPMOD)),
            "timestamptz" if params.is_empty() => Ok((ColumnType::Timestamp, TIMESTAMPTZ_TYPMOD)),
            "timestamp with time zone" if params.is_empty() => {
                Ok((ColumnType::Timestamp, TIMESTAMPTZ_TYPMOD))
            }
            "timestamp" if params.eq_ignore_ascii_case("(date)") => {
                Ok((ColumnType::Timestamp, DATE_TYPMOD))
            }
            "varchar" | "character varying" | "character" if params.is_empty() => {
                Ok((ColumnType::Symbol, SYMBOL_VARCHAR_TYPMOD))
            }
            "varchar" | "character varying" | "character" | "bpchar" | "char"
                if params.starts_with('(') && params.ends_with(')') =>
            {
                let n: u32 = params[1..params.len() - 1]
                    .trim()
                    .parse()
                    .map_err(|_| Error::InvalidColumnType(s.to_string()))?;
                if n == 0 || n > u32::MAX / 2 {
                    return Err(Error::InvalidColumnType(s.to_string()));
                }
                if matches!(lower_head.as_str(), "bpchar" | "char" | "character") {
                    Ok((ColumnType::Symbol, symbol_bpchar_typmod(n)))
                } else {
                    Ok((ColumnType::Symbol, symbol_varchar_typmod(n)))
                }
            }
            "text" if params.is_empty() => Ok((ColumnType::Symbol, SYMBOL_TEXT_TYPMOD)),
            "json" if params.is_empty() => Ok((ColumnType::Symbol, SYMBOL_JSON_TYPMOD)),
            "jsonb" if params.is_empty() => Ok((ColumnType::Symbol, SYMBOL_JSONB_TYPMOD)),
            "name" if params.is_empty() => Ok((ColumnType::Symbol, SYMBOL_NAME_TYPMOD)),
            "int2vector" if params.is_empty() => Ok((ColumnType::Symbol, SYMBOL_INT2VECTOR_TYPMOD)),
            "oidvector" if params.is_empty() => Ok((ColumnType::Symbol, SYMBOL_OIDVECTOR_TYPMOD)),
            _ if !params.is_empty() => Err(Error::InvalidColumnType(s.to_string())),
            "bool" => Ok((ColumnType::Bool, NUMERIC_UNCONSTRAINED)),
            "smallint" => Ok((ColumnType::Short, NUMERIC_UNCONSTRAINED)),
            "integer" => Ok((ColumnType::Int, NUMERIC_UNCONSTRAINED)),
            "long" => Ok((ColumnType::Long, NUMERIC_UNCONSTRAINED)),
            "uuid" | "guid" => Ok((ColumnType::Uuid, NUMERIC_UNCONSTRAINED)),
            "real" => Ok((ColumnType::Real, NUMERIC_UNCONSTRAINED)),
            "float" => Ok((ColumnType::Float, NUMERIC_UNCONSTRAINED)),
            "symbol" => Ok((ColumnType::Symbol, NUMERIC_UNCONSTRAINED)),
            "timestamp" => Ok((ColumnType::Timestamp, NUMERIC_UNCONSTRAINED)),
            other => Err(Error::InvalidColumnType(other.to_string())),
        }
    }
}

impl fmt::Display for ColumnType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A calendar date used to name a partition directory, formatted `YYYY.MM.DD`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date {
    year: u16,
    month: u8,
    day: u8,
}

impl Date {
    /// Construct a date, validating month/day against the proleptic Gregorian calendar.
    pub fn new(year: u16, month: u8, day: u8) -> Result<Self> {
        let label = format!("{year:04}.{month:02}.{day:02}");
        if year > 9999 {
            return Err(Error::InvalidDate(label));
        }
        if !(1..=12).contains(&month) {
            return Err(Error::InvalidDate(label));
        }
        let max_day = days_in_month(year, month);
        if day == 0 || day > max_day {
            return Err(Error::InvalidDate(label));
        }
        Ok(Date { year, month, day })
    }

    /// Parse a `YYYY.MM.DD` directory name.
    pub fn parse(s: &str) -> Result<Self> {
        let bytes = s.as_bytes();
        let well_formed = bytes.len() == 10
            && bytes.get(4) == Some(&b'.')
            && bytes.get(7) == Some(&b'.')
            && bytes
                .iter()
                .enumerate()
                .all(|(i, b)| i == 4 || i == 7 || b.is_ascii_digit());
        if !well_formed {
            return Err(Error::InvalidDate(s.to_string()));
        }
        let year: u16 = s[0..4]
            .parse()
            .map_err(|_| Error::InvalidDate(s.to_string()))?;
        let month: u8 = s[5..7]
            .parse()
            .map_err(|_| Error::InvalidDate(s.to_string()))?;
        let day: u8 = s[8..10]
            .parse()
            .map_err(|_| Error::InvalidDate(s.to_string()))?;
        Date::new(year, month, day)
    }

    /// Year component.
    pub fn year(self) -> u16 {
        self.year
    }

    /// Month component (1–12).
    pub fn month(self) -> u8 {
        self.month
    }

    /// Day-of-month component (1–31).
    pub fn day(self) -> u8 {
        self.day
    }
}

impl fmt::Display for Date {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:04}.{:02}.{:02}", self.year, self.month, self.day)
    }
}

fn is_leap_year(year: u16) -> bool {
    (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400)
}

fn days_in_month(year: u16, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 30,
    }
}

/// Validate a table or column name. Names become file/directory names under the
/// database root, so anything that could escape the root (separators, `.`/`..`,
/// leading dots colliding with metadata files such as `.schema`), contain
/// control characters, or collide with Windows reserved device names is rejected.
pub(crate) fn validate_name(name: &str) -> Result<()> {
    let invalid = || Error::InvalidName(name.to_string());
    if name.is_empty() || name.starts_with('.') || name.ends_with('.') {
        return Err(invalid());
    }
    // The escaped file stem must leave room for every derived file
    // name built from it (NAME_MAX minus the longest derived
    // overhead, #581); reject here (clear SQL error at
    // CREATE/ALTER/RENAME) rather than failing part-way through a
    // later seal/compress/recovery with an OS io error.
    if FileStem::from_identifier(name).as_str().len() > MAX_FILE_STEM_LEN {
        return Err(Error::NameTooLong(name.to_string()));
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
    {
        return Err(invalid());
    }
    let base = match name.split('.').next() {
        Some(b) => b.to_ascii_uppercase(),
        None => return Err(invalid()),
    };
    let reserved = matches!(
        base.as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    );
    if reserved {
        return Err(invalid());
    }
    Ok(())
}

/// A column default value (design §4.1, schema v2). `DEFAULT NULL`
/// is encoded as `None` on the column: every column is nullable with
/// a type NULL sentinel, so there is no observable difference. Bool
/// columns have no NULL encoding (values are 0/1 only).
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnDefault {
    /// Boolean default.
    Bool(bool),
    /// Short default.
    Short(i16),
    /// Int default.
    Int(i32),
    /// Long default.
    Long(i64),
    /// Real default.
    Real(f32),
    /// Float default.
    Float(f64),
    /// Symbol default (the symbol string, not a dictionary index).
    Symbol(String),
    /// Timestamp default (nanoseconds since the Unix epoch).
    Timestamp(i64),
    /// Numeric default (exact decimal; typmod-applied when stored).
    Numeric(crate::decimal::Decimal),
    /// UUID/GUID default (16 bytes; all-zero is rejected by validation).
    Uuid(crate::uuid::Uuid),
    /// Serial sequence default: allocate the next value from sequence
    /// `seq_id` on the leader (design §10). Legal on integer-family
    /// columns only; the concrete column type is validated by
    /// [`validate_schema`] because the default itself carries no type.
    NextVal(u64),
}

impl ColumnDefault {
    /// The column type this default belongs to.
    pub fn ty(&self) -> ColumnType {
        match self {
            ColumnDefault::Bool(_) => ColumnType::Bool,
            ColumnDefault::Short(_) => ColumnType::Short,
            ColumnDefault::Int(_) => ColumnType::Int,
            ColumnDefault::Long(_) => ColumnType::Long,
            ColumnDefault::Real(_) => ColumnType::Real,
            ColumnDefault::Float(_) => ColumnType::Float,
            ColumnDefault::Symbol(_) => ColumnType::Symbol,
            ColumnDefault::Timestamp(_) => ColumnType::Timestamp,
            ColumnDefault::Numeric(_) => ColumnType::Numeric,
            ColumnDefault::Uuid(_) => ColumnType::Uuid,
            // `NextVal` is type-polymorphic (Short/Int/Long). `Long` is a
            // placeholder here; [`validate_schema`] checks the real column
            // type. Callers that must distinguish use a direct match.
            ColumnDefault::NextVal(_) => ColumnType::Long,
        }
    }
}

/// One column of a table schema: a name, a type, a stable per-table
/// column id, and an optional default (design §4.1).
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnDef {
    /// Column name; also the name of its file inside the partition directory.
    pub name: String,
    /// Column type.
    pub ty: ColumnType,
    /// Stable per-table column id, assigned at CREATE (`1..=n` in
    /// creation order), never reused within a table's lifetime.
    /// `0` = unset (v1 files and freshly constructed definitions
    /// before normalization assigns positional ids).
    pub id: u32,
    /// Column default for future INSERT/COPY omissions and ADD COLUMN
    /// fill. `None` = no default (omissions fill the type's NULL
    /// sentinel, as before schema v2).
    pub default: Option<ColumnDefault>,
    /// PostgreSQL typmod for `Numeric` columns (see
    /// [`encode_numeric_typmod`]); [`NUMERIC_UNCONSTRAINED`] (`-1`)
    /// for unconstrained numeric and for every non-numeric type.
    pub typmod: i32,
}

impl ColumnDef {
    /// Construct a column definition, validating the name. The id is
    /// unset (`0`) and there is no default; schema entry points
    /// (table creation, `.schema` parsing, WAL decode) normalize ids
    /// positionally.
    pub fn new(name: impl Into<String>, ty: ColumnType) -> Result<Self> {
        let name = name.into();
        validate_name(&name)?;
        Ok(ColumnDef {
            name,
            ty,
            id: 0,
            default: None,
            typmod: NUMERIC_UNCONSTRAINED,
        })
    }

    /// Construct a column definition with a stable id and no default,
    /// validating the name.
    pub fn with_id(name: impl Into<String>, ty: ColumnType, id: u32) -> Result<Self> {
        let mut def = ColumnDef::new(name, ty)?;
        def.id = id;
        Ok(def)
    }

    /// Whether this column is a SQL `DATE`. Physically it is a TIMESTAMP
    /// at UTC midnight; the typmod marker is what distinguishes it.
    #[inline]
    pub fn is_date(&self) -> bool {
        self.ty == ColumnType::Timestamp && self.typmod == DATE_TYPMOD
    }

    /// Whether this is a SQL `TIME` (time of day). Physically it is
    /// 8-byte nanoseconds since midnight; the typmod marker is what
    /// distinguishes it.
    #[inline]
    pub fn is_time(&self) -> bool {
        self.ty == ColumnType::Timestamp && self.typmod == TIME_TYPMOD
    }

    /// Whether this is a SQL `TIMESTAMPTZ`. Physically it is the
    /// usual UTC epoch nanoseconds (the instant).
    #[inline]
    pub fn is_timestamptz(&self) -> bool {
        self.ty == ColumnType::Timestamp && self.typmod == TIMESTAMPTZ_TYPMOD
    }

    /// Whether this column is the designated-timestamp kind (an ordinary
    /// TIMESTAMP or TIMESTAMPTZ, not a DATE or TIME). DATE and TIME
    /// columns never key daily partitions.
    #[inline]
    pub fn is_timestamp_column(&self) -> bool {
        self.ty == ColumnType::Timestamp && self.typmod != DATE_TYPMOD && self.typmod != TIME_TYPMOD
    }

    /// Declared SQL type of a Symbol-backed column (TEXT, VARCHAR(n),
    /// CHAR(n), JSON, JSONB, NAME, arrays, ...). Non-Symbol columns are
    /// [`DeclaredSymbolType::Legacy`].
    pub fn declared_symbol_type(&self) -> DeclaredSymbolType {
        if self.ty == ColumnType::Symbol {
            decode_symbol_typmod(self.typmod)
        } else {
            DeclaredSymbolType::Legacy
        }
    }

    /// PostgreSQL `(atttypid, atttypmod)` for this column. Matches what
    /// PostgreSQL reports for the equivalent declared DDL, including
    /// `VARCHAR(n)`/`CHAR(n)` typmod `n + 4` and array type OIDs.
    pub fn pg_type_typmod(&self) -> (u32, i32) {
        if self.is_date() {
            return (1082, -1);
        }
        if self.is_time() {
            return (1083, -1);
        }
        if self.is_timestamptz() {
            return (1184, -1);
        }
        match self.ty {
            ColumnType::Bool => (16, -1),
            ColumnType::Short => (21, -1),
            ColumnType::Int => (23, -1),
            ColumnType::Long => (20, -1),
            ColumnType::Real => (700, -1),
            ColumnType::Float => (701, -1),
            ColumnType::Numeric => (1700, self.typmod),
            ColumnType::Timestamp => (1114, -1),
            ColumnType::Uuid => (2950, -1),
            ColumnType::Symbol => match decode_symbol_typmod(self.typmod) {
                DeclaredSymbolType::Legacy => (1043, -1),
                DeclaredSymbolType::Text => (25, -1),
                DeclaredSymbolType::Varchar(None) => (1043, -1),
                DeclaredSymbolType::Varchar(Some(n)) => (1043, n as i32 + 4),
                DeclaredSymbolType::Bpchar(n) => (1042, n as i32 + 4),
                DeclaredSymbolType::Json => (114, -1),
                DeclaredSymbolType::Jsonb => (3802, -1),
                DeclaredSymbolType::Name => (19, -1),
                DeclaredSymbolType::Int2Vector => (22, -1),
                DeclaredSymbolType::OidVector => (30, -1),
                DeclaredSymbolType::Int2Array => (1005, -1),
                DeclaredSymbolType::Array(oid) => (oid, -1),
            },
        }
    }

    /// PostgreSQL canonical type name (`format_type` without typmod
    /// decoration), e.g. `text`, `character varying`, `time without time
    /// zone`, `text[]`.
    pub fn pg_type_name(&self) -> String {
        let (_, _) = self.pg_type_typmod();
        if self.is_date() {
            return "date".into();
        }
        if self.is_time() {
            return "time without time zone".into();
        }
        if self.is_timestamptz() {
            return "timestamp with time zone".into();
        }
        match self.ty {
            ColumnType::Bool => "boolean".into(),
            ColumnType::Short => "smallint".into(),
            ColumnType::Int => "integer".into(),
            ColumnType::Long => "bigint".into(),
            ColumnType::Real => "real".into(),
            ColumnType::Float => "double precision".into(),
            ColumnType::Numeric => "numeric".into(),
            ColumnType::Timestamp => "timestamp without time zone".into(),
            ColumnType::Uuid => "uuid".into(),
            ColumnType::Symbol => match decode_symbol_typmod(self.typmod) {
                DeclaredSymbolType::Legacy => "varchar".into(),
                DeclaredSymbolType::Text => "text".into(),
                DeclaredSymbolType::Varchar(None) => "character varying".into(),
                DeclaredSymbolType::Varchar(Some(n)) => format!("character varying({n})"),
                DeclaredSymbolType::Bpchar(n) => format!("character({n})"),
                DeclaredSymbolType::Json => "json".into(),
                DeclaredSymbolType::Jsonb => "jsonb".into(),
                DeclaredSymbolType::Name => "name".into(),
                DeclaredSymbolType::Int2Vector => "int2vector".into(),
                DeclaredSymbolType::OidVector => "oidvector".into(),
                DeclaredSymbolType::Int2Array => "smallint[]".into(),
                DeclaredSymbolType::Array(oid) => {
                    format!("{}[]", pg_array_elem_name(oid).unwrap_or("text"))
                }
            },
        }
    }

    /// Precision of a constrained `numeric(p,s)` column; `None` for
    /// unconstrained numeric and all other types.
    pub fn precision(&self) -> Option<u16> {
        match self.ty {
            ColumnType::Numeric => numeric_precision(self.typmod),
            _ => None,
        }
    }

    /// Scale of a `numeric(p,s)` column (`0` when unconstrained or
    /// not numeric).
    pub fn scale(&self) -> i16 {
        match self.ty {
            ColumnType::Numeric => numeric_scale(self.typmod),
            _ => 0,
        }
    }

    /// Fixed on-disk width of one value in bytes, or `None` for the
    /// variable numeric tier (precision > 38 or unconstrained;
    /// task N6), which has no fixed width.
    pub fn fixed_width(&self) -> Option<usize> {
        match self.ty {
            ColumnType::Bool => Some(1),
            ColumnType::Short => Some(2),
            ColumnType::Int | ColumnType::Real => Some(4),
            // Declared TEXT/VARCHAR/... columns are offsets+blob
            // (issue #226): no fixed width. Declared SYMBOL stays a
            // 4-byte dictionary index.
            ColumnType::Symbol if self.is_text_var_column() => None,
            ColumnType::Symbol => Some(4),
            ColumnType::Long | ColumnType::Float | ColumnType::Timestamp => Some(8),
            ColumnType::Numeric => match self.precision() {
                Some(p) if p <= 18 => Some(8),
                Some(p) if p <= 38 => Some(16),
                _ => None,
            },
            ColumnType::Uuid => Some(16),
        }
    }

    /// On-disk width of one value in bytes (design §4.1): the fixed
    /// tier width for fixed-width columns, and `0` for the variable
    /// numeric tier, which has no fixed width. Callers that divide
    /// file lengths by the width must handle the variable tier
    /// separately (recovery rejects it until task N6).
    pub fn width(&self) -> usize {
        self.fixed_width().unwrap_or(0)
    }

    /// Whether this is a variable-tier numeric column (no fixed
    /// width; storage arrives in task N6).
    pub fn is_variable_numeric(&self) -> bool {
        self.ty == ColumnType::Numeric && self.fixed_width().is_none()
    }

    /// Whether this declared string column uses per-partition
    /// offsets+blob text storage instead of the global symbol
    /// dictionary (issue #226): declared TEXT / VARCHAR / CHAR /
    /// JSON / JSONB / NAME (the typmod markers), as opposed to a
    /// declared SYMBOL column (typmod [`NUMERIC_UNCONSTRAINED`] /
    /// Legacy, which includes the Rust-API `ColumnType::Symbol`
    /// default) and array/vector columns, which stay interned.
    pub fn is_text_var_column(&self) -> bool {
        self.ty == ColumnType::Symbol
            && matches!(
                decode_symbol_typmod(self.typmod),
                DeclaredSymbolType::Text
                    | DeclaredSymbolType::Varchar(_)
                    | DeclaredSymbolType::Bpchar(_)
                    | DeclaredSymbolType::Json
                    | DeclaredSymbolType::Jsonb
                    | DeclaredSymbolType::Name
            )
    }

    /// Whether this column's on-disk form is the variable-length
    /// offsets+blob pair (variable numeric tier or text-var): the
    /// column file holds `rows + 1` `u64` offsets and the companion
    /// `<col>.varblob` file holds the concatenated records. Sites
    /// that only manipulate the pair (row counts, truncation,
    /// segment merge, recovery, file enumeration) use this
    /// predicate; sites that encode/decode payloads branch on
    /// [`Self::is_variable_numeric`] vs [`Self::is_text_var_column`].
    pub fn is_var_blob_storage(&self) -> bool {
        self.is_variable_numeric() || self.is_text_var_column()
    }

    /// [`ColumnDef::width`] as a fallible value. Fixed-width sites
    /// call this; variable numeric columns have no fixed width and
    /// must take the offset-pair path instead (design §5.4). Kept
    /// fallible so a stray width-dividing call cannot divide by zero.
    pub(crate) fn require_fixed_width(&self) -> Result<usize> {
        self.fixed_width().ok_or_else(|| {
            Error::Unsupported(format!(
                "column {:?} uses the variable numeric tier and has no fixed width",
                self.name
            ))
        })
    }
}

/// Assign stable ids to columns whose id is unset (`0`): the first
/// unused id at or after one past the largest set id, in schema
/// order. An all-unset schema therefore gets `1..=n` positionally —
/// the id assignment a v1 directory implicitly had. Idempotent for
/// fully assigned schemas. (Duplicate *set* ids are left for
/// [`validate_schema`] to reject.)
pub(crate) fn normalize_column_ids(schema: &mut [ColumnDef]) {
    let mut used: HashSet<u32> = schema.iter().map(|c| c.id).filter(|&id| id != 0).collect();
    let mut next = used.iter().max().copied().unwrap_or(0) + 1;
    for col in schema.iter_mut() {
        if col.id == 0 {
            while used.contains(&next) {
                next += 1;
            }
            col.id = next;
            used.insert(next);
            next += 1;
        }
    }
}

/// Stable per-table id for a table name (design §4.1): FNV-1a over
/// the lowercased name, so CREATE on every node (leader WAL replay,
/// discovery, legacy-directory upgrade) derives the same id without
/// a registry file. Advisory identity only — records carrying a
/// table id also carry the name current at their log position.
/// Never returns `0` (that means "unset").
pub(crate) fn stable_table_id(name: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in name.to_ascii_lowercase().bytes() {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    if hash == 0 {
        1
    } else {
        hash
    }
}

/// A table schema: an ordered list of columns. Batch vectors must match it exactly.
pub type Schema = Vec<ColumnDef>;

/// Validate a schema: non-empty, valid names, no duplicate names,
/// no duplicate non-zero ids, and defaults typed for their column.
pub(crate) fn validate_schema(schema: &[ColumnDef]) -> Result<()> {
    if schema.is_empty() {
        return Err(Error::EmptySchema);
    }
    let mut seen = HashSet::with_capacity(schema.len());
    let mut seen_ids: HashSet<u32> = HashSet::new();
    for column in schema {
        validate_name(&column.name)?;
        if !seen.insert(column.name.clone()) {
            return Err(Error::DuplicateColumn(column.name.clone()));
        }
        if column.id != 0 && !seen_ids.insert(column.id) {
            return Err(Error::InvalidSchemaFile(format!(
                "duplicate column id {} for column {:?}",
                column.id, column.name
            )));
        }
        // Typmod discipline (design §4.1): only numeric columns carry
        // one, and a constrained typmod must decode to a legal
        // (precision, scale) pair.
        match column.ty {
            ColumnType::Numeric => {
                if column.typmod != NUMERIC_UNCONSTRAINED {
                    let p = numeric_precision(column.typmod);
                    let s = numeric_scale(column.typmod);
                    if p.is_none_or(|p| !validate_numeric_typmod(p, s)) {
                        return Err(Error::InvalidSchemaFile(format!(
                            "bad numeric typmod {} for column {:?}",
                            column.typmod, column.name
                        )));
                    }
                }
            }
            _ if matches!(
                column.typmod,
                DATE_TYPMOD | TIME_TYPMOD | TIMESTAMPTZ_TYPMOD
            ) && column.ty == ColumnType::Timestamp => {}
            ColumnType::Symbol if is_valid_symbol_typmod(column.typmod) => {}
            _ if column.typmod != NUMERIC_UNCONSTRAINED => {
                return Err(Error::InvalidSchemaFile(format!(
                    "typmod {} on non-numeric column {:?}",
                    column.typmod, column.name
                )));
            }
            _ => {}
        }
        if let Some(default) = &column.default {
            // `NextVal` is the one type-polymorphic default: legal on any
            // integer-family column, with the sequence id as its payload.
            if matches!(default, ColumnDefault::NextVal(_)) {
                if !matches!(
                    column.ty,
                    ColumnType::Short | ColumnType::Int | ColumnType::Long
                ) {
                    return Err(Error::InvalidSchemaFile(format!(
                        "nextval default on non-integer column {:?}",
                        column.name
                    )));
                }
            } else if default.ty() != column.ty {
                return Err(Error::InvalidSchemaFile(format!(
                    "default for column {:?} has type {}, expected {}",
                    column.name,
                    default.ty().as_str(),
                    column.ty.as_str()
                )));
            }
            // A default equal to the type's NULL sentinel could never
            // be written as a value (22003 on the write paths), so it
            // is rejected here instead of failing later inserts.
            // (A NaN `Real` default is accepted, like `Float`'s: it
            // fills as NULL, and encoding `rnan` round-trips it.)
            let sentinel_default = match default {
                ColumnDefault::Short(n) => *n == SHORT_NULL,
                ColumnDefault::Int(n) => *n == INT_NULL,
                ColumnDefault::Uuid(u) => u.is_null(),
                _ => false,
            };
            if sentinel_default {
                return Err(Error::InvalidSchemaFile(format!(
                    "default for column {:?} is the type's NULL sentinel",
                    column.name
                )));
            }
            if let ColumnDefault::Numeric(v) = default {
                // A fixed-tier numeric default must convert under the
                // column typmod (overflow/specials rejected here so a
                // bad default fails schema validation, not later
                // inserts that omit the column).
                if column.ty == ColumnType::Numeric && column.fixed_width().is_some() {
                    v.to_fixed_coeff(column.typmod).map_err(|_| {
                        Error::InvalidSchemaFile(format!(
                            "numeric default for column {:?} does not fit its typmod",
                            column.name
                        ))
                    })?;
                }
            }
            if let ColumnDefault::Symbol(s) = default {
                if s.contains('\0') {
                    return Err(Error::InvalidSchemaFile(format!(
                        "symbol default for column {:?} contains a NUL byte",
                        column.name
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Percent-encode a symbol default for `.schema` v2: every byte
/// outside `[A-Za-z0-9._-]` becomes `%XX` (uppercase hex).
fn percent_encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for &b in text.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn percent_decode(text: &str) -> Result<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = text
                .get(i + 1..i + 3)
                .ok_or_else(|| Error::InvalidSchemaFile("truncated % escape".into()))?;
            let v = u8::from_str_radix(hex, 16)
                .map_err(|_| Error::InvalidSchemaFile(format!("bad % escape %{hex}")))?;
            out.push(v);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|e| Error::InvalidSchemaFile(format!("invalid utf8: {e}")))
}

/// Encode a column default in the `.schema` v2 `<enc>` grammar:
/// `b0|b1 | h<i16> | i<i32> | l<i64> | r<f32 decimal> |
/// f<f64 decimal> | t<ns i64> | s<percent-encoded> |
/// n<decimal> | u<uuid> | q<seq_id u64>`.
fn encode_default(default: &ColumnDefault) -> String {
    match default {
        ColumnDefault::Bool(b) => (if *b { "b1" } else { "b0" }).to_string(),
        ColumnDefault::Short(n) => format!("h{n}"),
        ColumnDefault::Int(n) => format!("i{n}"),
        ColumnDefault::Long(n) => format!("l{n}"),
        ColumnDefault::Real(f) => {
            if f.is_nan() {
                "rnan".to_string()
            } else if f.is_infinite() {
                if *f > 0.0 {
                    "rinf".to_string()
                } else {
                    "r-inf".to_string()
                }
            } else {
                format!("r{f}")
            }
        }
        ColumnDefault::Float(f) => {
            if f.is_nan() {
                "fnan".to_string()
            } else if f.is_infinite() {
                if *f > 0.0 {
                    "finf".to_string()
                } else {
                    "f-inf".to_string()
                }
            } else {
                format!("f{f}")
            }
        }
        ColumnDefault::Timestamp(ns) => format!("t{ns}"),
        ColumnDefault::Symbol(s) => format!("s{}", percent_encode(s)),
        ColumnDefault::Numeric(v) => format!("n{}", v.to_display_string()),
        ColumnDefault::Uuid(u) => format!("u{u}"),
        ColumnDefault::NextVal(id) => format!("q{id}"),
    }
}

fn decode_default(enc: &str) -> Result<ColumnDefault> {
    let bad = || Error::InvalidSchemaFile(format!("bad default encoding {enc:?}"));
    let (tag, rest) = enc.split_at(1.min(enc.len()));
    // split_at above with len 0 is fine ("" -> tag ""), handled here.
    match (tag, rest) {
        ("b", "0") => Ok(ColumnDefault::Bool(false)),
        ("b", "1") => Ok(ColumnDefault::Bool(true)),
        ("h", digits) => digits
            .parse::<i16>()
            .map(ColumnDefault::Short)
            .map_err(|_| bad()),
        ("i", digits) => digits
            .parse::<i32>()
            .map(ColumnDefault::Int)
            .map_err(|_| bad()),
        ("l", digits) => digits
            .parse::<i64>()
            .map(ColumnDefault::Long)
            .map_err(|_| bad()),
        ("r", digits) => match digits {
            "nan" => Ok(ColumnDefault::Real(f32::NAN)),
            "inf" => Ok(ColumnDefault::Real(f32::INFINITY)),
            "-inf" => Ok(ColumnDefault::Real(f32::NEG_INFINITY)),
            _ => digits
                .parse::<f32>()
                .map(ColumnDefault::Real)
                .map_err(|_| bad()),
        },
        ("f", digits) => match digits {
            "nan" => Ok(ColumnDefault::Float(f64::NAN)),
            "inf" => Ok(ColumnDefault::Float(f64::INFINITY)),
            "-inf" => Ok(ColumnDefault::Float(f64::NEG_INFINITY)),
            _ => digits
                .parse::<f64>()
                .map(ColumnDefault::Float)
                .map_err(|_| bad()),
        },
        ("t", digits) => digits
            .parse::<i64>()
            .map(ColumnDefault::Timestamp)
            .map_err(|_| bad()),
        ("s", encoded) => Ok(ColumnDefault::Symbol(percent_decode(encoded)?)),
        ("n", text) => crate::decimal::Decimal::parse(text)
            .map(ColumnDefault::Numeric)
            .map_err(|_| bad()),
        ("u", text) => crate::uuid::Uuid::parse(text)
            .map(ColumnDefault::Uuid)
            .map_err(|_| bad()),
        ("q", digits) => digits
            .parse::<u64>()
            .map(ColumnDefault::NextVal)
            .map_err(|_| bad()),
        _ => Err(bad()),
    }
}

/// Render one column in v1 (`name:type`) or v2
/// (`name:type#<id>[:default=<enc>]`) form.
fn format_column(column: &ColumnDef, v2: bool) -> String {
    let mut out = String::new();
    out.push_str(&column.name);
    out.push(':');
    if column.ty == ColumnType::Timestamp && column.typmod == DATE_TYPMOD {
        // A DATE is a TIMESTAMP at UTC midnight on disk; the distinct
        // token preserves the SQL type without changing any byte.
        out.push_str("date");
    } else if column.ty == ColumnType::Timestamp && column.typmod == TIME_TYPMOD {
        out.push_str("time");
    } else if column.ty == ColumnType::Timestamp && column.typmod == TIMESTAMPTZ_TYPMOD {
        out.push_str("timestamptz");
    } else if column.ty == ColumnType::Symbol {
        match symbol_typmod_token(decode_symbol_typmod(column.typmod)) {
            Some(token) => out.push_str(&token),
            None => out.push_str(column.ty.as_str()),
        }
    } else {
        out.push_str(column.ty.as_str());
    }
    // v2.1 grammar (design §4.2): a constrained numeric column
    // carries its `(p,s)` in the type token itself.
    if column.ty == ColumnType::Numeric {
        if let Some(p) = column.precision() {
            out.push_str(&format!("({p},{})", column.scale()));
        }
    }
    if v2 {
        if column.id != 0 {
            out.push_str(&format!("#{}", column.id));
        }
        if let Some(default) = &column.default {
            out.push_str(":default=");
            out.push_str(&encode_default(default));
        }
    }
    out.push('\n');
    out
}

/// Render a schema in `.schema` file format: one column per line.
/// Columns with unset ids and no defaults keep the exact v1 text;
/// any schema carrying ids or defaults is rendered in v2 form
/// (without header lines — see [`format_schema_with_header`]).
pub fn format_schema(schema: &[ColumnDef]) -> String {
    let v2 = schema
        .iter()
        .any(|c| c.id != 0 || c.default.is_some() || c.typmod != NUMERIC_UNCONSTRAINED);
    let mut out = String::new();
    for column in schema {
        out.push_str(&format_column(column, v2));
    }
    out
}

/// On-disk format version declared by every `.schema` file this build
/// writes. v1 directories (written before the marker existed) carry no
/// marker and are read as format 1. v2 adds WAL record kinds 20/21/22
/// (compress, vacuum, update) and the per-partition state they publish;
/// v3 adds the NULL boolean storage sentinel [`BOOL_NULL`] (`2`): a
/// boolean byte may now be `2` (NULL) as well as `0`/`1`. A pre-v3 build
/// reads byte `2` as truthy, so a data directory that can contain NULL
/// booleans must be refused by an older binary. Bumping the marker makes
/// every directory written by this build declare v3, which older builds
/// (which understand at most v2) reject with an explicit, named-line
/// error instead of silently misreading NULL booleans as `true`;
/// v4 adds materialized views (WAL kinds 34/35/36 and the on-disk
/// matview registry): a v3 binary cannot decode those records and would
/// otherwise silently skip the view and answer `table not found`, so v4
/// makes an older binary refuse to open the directory outright — the
/// same feature gate that already fences v2 (kinds 20/21/22), v3
/// (NULL booleans) and that streaming peers get from `PROTO_VERSION`.
///
/// The marker line is deliberately *not* a `#` comment: builds that do
/// not understand it reject the `.schema` file with an error that names
/// the line, rather than silently reading a generation whose update
/// overlay / compression / boolean NULLs / materialized views they
/// cannot see. A build that understands the marker refuses any
/// version greater than [`DISK_FORMAT_VERSION`].
///
/// v5 (issue #214) replaces the shared symbol dictionary file (`sym`)
/// with a length-prefixed format so SYMBOL/VARCHAR/TEXT values may
/// contain `\n`/`\r` (any character except NUL). Older directories are
/// dual-read and migrated in place on the first writer open (indexes
/// preserved); see `crate::symbol`. An older binary refuses a v5
/// directory via this marker once a schema is rewritten, and via the
/// dictionary's non-UTF-8 magic header even before that.
///
/// v6 (issue #226) moves declared TEXT/VARCHAR/CHAR/JSON/JSONB/NAME
/// columns out of the global dictionary into per-partition
/// offsets+blob storage (SYMBOL stays interned). Per the owner
/// decision there are no users yet and no backwards compatibility:
/// a v6 build refuses any other marked version outright (no
/// conversion/migration code), and an older binary refuses a v6
/// directory via this marker / the protocol bump.
///
/// v7 (issue #226 round 2) adds tag `0x02` dictionary-reference records
/// inside the same per-partition text blob (first-occurrence literals
/// are the local dictionary; past 16,384 distinct values writers emit
/// literals only). Exact-version refusal as above; no migration.
///
/// v8 (issues #390/#395) gives the shared symbol dictionary a
/// per-entry CRC32C (format v3 in `crate::symbol`) so a same-length
/// flip inside a symbol name is detected at open, by `verify-data`
/// and by both backup paths. The dictionary file itself is migrated
/// in place on the first writer open (legacy/v2 -> v3, indexes
/// preserved, crash-safe rename); the version marker still refuses
/// older directories outright, exactly as above.
///
/// v9 (issue #397 Step 1a) reserves the per-partition `.manifest` and
/// per-table `<table>.durable` records (format/types only in 1a; the
/// checkpoint writer and boot cut land in later steps). Exact-version
/// refusal as above; no migration — a v8-or-older marked directory is
/// refused loudly.
///
/// v10 (issue #405 step 405-1) frames carry the proposing leader id
/// (WAL frame v3) and `term_leaders` is deleted; pre-v10 WALs/data
/// dirs are refused loudly by the existing exact-version guards.
/// v11 (issue #404 F1+#456): the `VacuumPartition` WAL record
/// (kind 21) drops its predicted post-state descriptor for the
/// source layout plus tombstone/UPDATE overlay identities and
/// their stored pointer CRCs, so the kind-21 payload shape changes
/// again vs both v9 and the v10 shape. Exact-version refusal as
/// above; no migration — a v10-or-older marked directory (and its
/// WAL) is refused loudly instead of being misdecoded.
/// (Issue #485 round 2 adds a trailing optional `deleted_min_pos`
/// to kind 21 only; the new decoder reads legacy frames with
/// `None`, an old decoder fails the exact-consumption check
/// loudly on the trailing bytes, and no other on-disk structure
/// changes — so the disk format stays v11 and only the wire
/// protocol bumps, see `PROTO_VERSION`.)
/// v12 (issues #565/#566): column file names are the escaped stems
/// from [`column_file_name`] instead of verbatim column names, so
/// no column file can collide with a derived file name. A
/// v11-or-older marked directory is refused loudly (exact-version
/// rule above); no migration.
pub const DISK_FORMAT_VERSION: u32 = 12;

/// First token of the on-disk format marker line.
pub const DISK_FORMAT_MARKER_PREFIX: &str = "ESUYO-FORMAT-";

/// The exact marker line written to new `.schema` files. The trailing
/// text makes the refusal message self-explaining on builds that do not
/// recognise the marker at all.
pub fn disk_format_marker_line() -> String {
    format!(
        "{DISK_FORMAT_MARKER_PREFIX}{DISK_FORMAT_VERSION}-REQUIRES-V{DISK_FORMAT_VERSION}-OR-NEWER"
    )
}

/// Render a schema with a format marker, `#table`/`#version` header
/// lines and v2 column lines (design §4.1). `table_id == 0` omits the
/// `#table` line (unset identity); the `#version` line is always written.
pub fn format_schema_with_header(schema: &[ColumnDef], table_id: u64, version: u64) -> String {
    let mut out = format!("{}\n", disk_format_marker_line());
    if table_id != 0 {
        out.push_str(&format!("#table {table_id}\n"));
    }
    out.push_str(&format!("#version {version}\n"));
    for column in schema {
        out.push_str(&format_column(column, true));
    }
    out
}

/// A `.schema` file's full contents: its columns plus the header
/// identity (`#table` unset and version 1 for a v1 file).
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedSchema {
    /// Column definitions, ids normalized (v1 positional assignment
    /// when the file carries none).
    pub columns: Vec<ColumnDef>,
    /// Stable table id from the `#table` header, if present.
    pub table_id: Option<u64>,
    /// Schema version from the `#version` header (1 when absent).
    pub version: u64,
}

/// Parse `.schema` file contents: v1 lines (`name:type`), v2 lines
/// (`name:type#<id>[:default=<enc>]`), `#table`/`#version` headers,
/// and comments (other `#` lines), freely mixed. Columns without an
/// explicit id get positional ids (the v1 assignment).
pub fn parse_schema_file_text(text: &str) -> Result<ParsedSchema> {
    let mut columns: Vec<ColumnDef> = Vec::new();
    let mut table_id: Option<u64> = None;
    let mut version: u64 = 1;
    for (index, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let lineno = index + 1;
        // On-disk format marker (see DISK_FORMAT_VERSION). Older
        // builds have no marker (format 1) and parse normally. A
        // marker this build does not understand is a hard refusal:
        // never read a generation whose layout we cannot decode.
        // A real column line always contains `:`, so only a bare
        // marker line can be mistaken for one.
        if !line.contains(':') {
            if let Some(rest) = line.strip_prefix(DISK_FORMAT_MARKER_PREFIX) {
                let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
                let marked = digits.parse::<u32>().map_err(|_| {
                    Error::InvalidSchemaFile(format!("line {lineno}: bad format marker {line:?}"))
                })?;
                if marked != DISK_FORMAT_VERSION {
                    return Err(Error::UnsupportedFormat(format!(
                        "version {marked} in {line:?} (this build requires format \
                         version {DISK_FORMAT_VERSION} exactly; older data directories \
                         are not converted — recreate the directory with this build, \
                         and stop every node / upgrade all binaries on a mismatch)"
                    )));
                }
                continue;
            }
        }
        if let Some(header) = line.strip_prefix('#') {
            let header = header.trim();
            if let Some(rest) = header.strip_prefix("table ") {
                table_id = Some(rest.trim().parse::<u64>().map_err(|_| {
                    Error::InvalidSchemaFile(format!("line {lineno}: bad #table header {line:?}"))
                })?);
            } else if let Some(rest) = header.strip_prefix("version ") {
                version = rest.trim().parse::<u64>().map_err(|_| {
                    Error::InvalidSchemaFile(format!("line {lineno}: bad #version header {line:?}"))
                })?;
            }
            // Any other `#...` line is a comment.
            continue;
        }
        let (name, rest) = line.split_once(':').ok_or_else(|| {
            Error::InvalidSchemaFile(format!("line {lineno}: expected `name:type`, got {line:?}"))
        })?;
        // `rest` is `type[#<id>][:default=<enc>]`.
        let (ty_id, default_enc) = match rest.split_once(':') {
            Some((ty_id, after)) => {
                let enc = after.strip_prefix("default=").ok_or_else(|| {
                    Error::InvalidSchemaFile(format!(
                        "line {lineno}: expected `:default=<enc>`, got {line:?}"
                    ))
                })?;
                (ty_id, Some(enc))
            }
            None => (rest, None),
        };
        let (ty_text, id_text) = match ty_id.split_once('#') {
            Some((t, i)) => (t, Some(i)),
            None => (ty_id, None),
        };
        let (ty, typmod) = ColumnType::parse_with_typmod(ty_text.trim())?;
        let mut def = ColumnDef::new(name.trim(), ty)?;
        def.typmod = typmod;
        if let Some(id_text) = id_text {
            def.id = id_text.trim().parse::<u32>().map_err(|_| {
                Error::InvalidSchemaFile(format!("line {lineno}: bad column id {id_text:?}"))
            })?;
        }
        if let Some(enc) = default_enc {
            def.default = Some(decode_default(enc.trim())?);
        }
        columns.push(def);
    }
    normalize_column_ids(&mut columns);
    validate_schema(&columns)?;
    Ok(ParsedSchema {
        columns,
        table_id,
        version,
    })
}

/// Parse `.schema` file contents (`name:type` per line), accepting
/// the v2 forms and headers of [`parse_schema_file_text`] and
/// returning only the columns.
pub fn parse_schema_text(text: &str) -> Result<Vec<ColumnDef>> {
    Ok(parse_schema_file_text(text)?.columns)
}

/// Read and parse the `.schema` file at `path`, including headers.
pub(crate) fn read_schema_file_full(path: &Path) -> Result<ParsedSchema> {
    let text = fs::read_to_string(path)
        .map_err(|e| Error::InvalidSchemaFile(format!("{}: {e}", path.display())))?;
    parse_schema_file_text(&text).map_err(|e| match e {
        Error::InvalidSchemaFile(message) => {
            Error::InvalidSchemaFile(format!("{}: {message}", path.display()))
        }
        other => other,
    })
}

/// Read and parse the `.schema` file at `path`.
pub(crate) fn read_schema_file(path: &Path) -> Result<Vec<ColumnDef>> {
    Ok(read_schema_file_full(path)?.columns)
}

/// Whether the `.schema` file at `path` exists but is empty — the torn
/// remnant of a create interrupted by a hard kill between file creation
/// and content write. Such a file carries no schema information (the
/// writer that created it had not written any column data yet), so
/// discovery/recovery treat it as absent rather than failing the open;
/// a handle that knows the schema rewrites it on next use. Non-empty
/// but unparseable files remain hard errors.
pub(crate) fn schema_file_is_empty(path: &Path) -> bool {
    fs::metadata(path).is_ok_and(|m| m.is_file() && m.len() == 0)
}

fn write_schema_text(path: &Path, text: &str) -> Result<()> {
    let mut tmp_os = path.as_os_str().to_owned();
    tmp_os.push(".tmp");
    let tmp = PathBuf::from(tmp_os);
    {
        let mut f = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        f.write_all(text.as_bytes())?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    // F-09: journal the rename (parent = partition dir) before
    // reporting the schema persisted; first appends ack rows
    // against this entry.
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            crate::partition::sync_dir(parent)?;
        }
    }
    Ok(())
}

/// Write `schema` to the `.schema` file at `path` atomically (written
/// to a temp file, fsynced, then renamed over), so a crash mid-write
/// cannot leave a torn/empty schema file behind. The text is
/// [`format_schema`] form (v1 for id-less schemas, v2 column lines
/// otherwise, no headers).
// Retained for the partition unit tests (which seed v1-shaped
// schema files); production writers use the header form below.
#[allow(dead_code)]
pub(crate) fn write_schema_file(path: &Path, schema: &[ColumnDef]) -> Result<()> {
    write_schema_text(path, &format_schema(schema))
}

/// Write `schema` to the `.schema` file at `path` atomically, in v2
/// form with `#table`/`#version` headers (design §4.1). This is the
/// writer the table handle uses on fresh partitions, so a v1
/// directory is upgraded to v2 on its next schema write.
pub(crate) fn write_schema_file_with_header(
    path: &Path,
    schema: &[ColumnDef],
    table_id: u64,
    version: u64,
) -> Result<()> {
    write_schema_text(path, &format_schema_with_header(schema, table_id, version))
}

/// A column-wise batch of typed vectors, supplied to [`crate::Table::append`].
///
/// There must be exactly one vector per schema column, in schema order, and all
/// vectors must have the same length. `SymbolStr` vectors are interned into the
/// shared dictionary during append (`None` becomes the [`SYMBOL_NULL`] index);
/// `Symbol` vectors carry raw dictionary indexes and are validated against it.
#[derive(Debug, Clone)]
pub enum ColumnData {
    /// Bool bytes: 0 = false, 1 = true, [`BOOL_NULL`] = NULL.
    Bool(Vec<u8>),
    /// Short values; [`SHORT_NULL`] is null.
    Short(Vec<i16>),
    /// Int values; [`INT_NULL`] is null.
    Int(Vec<i32>),
    /// Long values; [`LONG_NULL`] is null.
    Long(Vec<i64>),
    /// Real values; NaN is null.
    Real(Vec<f32>),
    /// Float values; NaN is null.
    Float(Vec<f64>),
    /// Raw symbol dictionary indexes; [`SYMBOL_NULL`] is null.
    Symbol(Vec<u32>),
    /// Symbol strings to intern on append; `None` is null.
    SymbolStr(Vec<Option<String>>),
    /// Timestamp values (ns since epoch); [`TIMESTAMP_NULL`] is null.
    Timestamp(Vec<i64>),
    /// Fixed-tier numeric coefficients (precision ≤ 18), scaled by
    /// the column typmod; [`NUMERIC8_NULL`] is null.
    Numeric8(Vec<i64>),
    /// Fixed-tier numeric coefficients (precision 19..=38), scaled
    /// by the column typmod; [`NUMERIC16_NULL`] is null.
    Numeric16(Vec<i128>),
    /// Variable-tier numeric values (precision > 38 or unconstrained),
    /// owned exact decimals; `None` is null. In-memory batches and WAL
    /// records carry owned decimals; the on-disk form is the offset
    /// pair (design §5.4, task N6).
    NumericVar(Vec<Option<crate::decimal::Decimal>>),
    /// 16-byte UUID/GUID values; [`UUID_NULL`] is null.
    Uuid(Vec<crate::uuid::Uuid>),
}

impl ColumnData {
    /// Convenience constructor for a str-symbol column with no nulls.
    pub fn symbol_strs(symbols: &[&str]) -> Self {
        ColumnData::SymbolStr(symbols.iter().map(|s| Some((*s).to_string())).collect())
    }

    /// The schema type this vector belongs to (`SymbolStr` counts as `Symbol`).
    pub fn column_type(&self) -> ColumnType {
        match self {
            ColumnData::Bool(_) => ColumnType::Bool,
            ColumnData::Short(_) => ColumnType::Short,
            ColumnData::Int(_) => ColumnType::Int,
            ColumnData::Long(_) => ColumnType::Long,
            ColumnData::Real(_) => ColumnType::Real,
            ColumnData::Float(_) => ColumnType::Float,
            ColumnData::Symbol(_) | ColumnData::SymbolStr(_) => ColumnType::Symbol,
            ColumnData::Timestamp(_) => ColumnType::Timestamp,
            ColumnData::Numeric8(_) | ColumnData::Numeric16(_) | ColumnData::NumericVar(_) => {
                ColumnType::Numeric
            }
            ColumnData::Uuid(_) => ColumnType::Uuid,
        }
    }

    /// On-disk width of one value in bytes (the materialised width;
    /// `SymbolStr` counts as its eventual symbol-index width).
    /// `NumericVar` has no fixed width: `0` signals callers to take the
    /// offset-pair path.
    pub fn width(&self) -> usize {
        match self {
            ColumnData::Bool(_) => 1,
            ColumnData::Short(_) => 2,
            ColumnData::Int(_)
            | ColumnData::Real(_)
            | ColumnData::Symbol(_)
            | ColumnData::SymbolStr(_) => 4,
            ColumnData::Long(_) | ColumnData::Float(_) | ColumnData::Timestamp(_) => 8,
            ColumnData::Numeric8(_) => 8,
            ColumnData::Numeric16(_) => 16,
            ColumnData::NumericVar(_) => 0,
            ColumnData::Uuid(_) => 16,
        }
    }

    /// Number of values in the vector.
    pub fn len(&self) -> usize {
        match self {
            ColumnData::Bool(v) => v.len(),
            ColumnData::Short(v) => v.len(),
            ColumnData::Int(v) => v.len(),
            ColumnData::Long(v) => v.len(),
            ColumnData::Real(v) => v.len(),
            ColumnData::Float(v) => v.len(),
            ColumnData::Symbol(v) => v.len(),
            ColumnData::SymbolStr(v) => v.len(),
            ColumnData::Timestamp(v) => v.len(),
            ColumnData::Numeric8(v) => v.len(),
            ColumnData::Numeric16(v) => v.len(),
            ColumnData::NumericVar(v) => v.len(),
            ColumnData::Uuid(v) => v.len(),
        }
    }

    /// Whether the vector is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A batch of columns to append to one partition. See [`ColumnData`].
#[derive(Debug, Clone)]
pub struct Batch {
    columns: Vec<ColumnData>,
}

impl Batch {
    /// Wrap column vectors (in schema order) as a batch.
    pub fn new(columns: Vec<ColumnData>) -> Self {
        Batch { columns }
    }

    /// The column vectors, in schema order.
    pub fn columns(&self) -> &[ColumnData] {
        &self.columns
    }

    /// Number of column vectors supplied.
    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    /// Rows per column (length of the first column, or 0 for an empty batch).
    pub fn row_count(&self) -> usize {
        self.columns.first().map_or(0, ColumnData::len)
    }

    /// Whether the batch carries zero rows.
    pub fn is_empty(&self) -> bool {
        self.row_count() == 0
    }

    pub(crate) fn into_columns(self) -> Vec<ColumnData> {
        self.columns
    }
}

impl From<Vec<ColumnData>> for Batch {
    fn from(columns: Vec<ColumnData>) -> Self {
        Batch::new(columns)
    }
}

/// A typed column slice borrowed from a memory-mapped partition file.
#[derive(Debug, Clone, Copy)]
pub enum ColumnSlice<'a> {
    /// Bool values (0/1).
    Bool(&'a [u8]),
    /// Short values.
    Short(&'a [i16]),
    /// Int values.
    Int(&'a [i32]),
    /// Long values.
    Long(&'a [i64]),
    /// Real values.
    Real(&'a [f32]),
    /// Float values.
    Float(&'a [f64]),
    /// Symbol dictionary indexes.
    Symbol(&'a [u32]),
    /// Timestamp values (ns since epoch).
    Timestamp(&'a [i64]),
    /// Fixed-tier numeric coefficients (8-byte tier) at `scale`
    /// (from the column typmod; [`NUMERIC8_NULL`] is null).
    Numeric8 { coeff: &'a [i64], scale: i32 },
    /// Fixed-tier numeric coefficients (16-byte tier) at `scale`
    /// ([`NUMERIC16_NULL`] is null).
    Numeric16 { coeff: &'a [i128], scale: i32 },
    /// Variable-tier numeric values: `offsets[i]..offsets[i+1]` bounds
    /// each row's record in `blob`; an equal pair (`offsets[i] ==
    /// offsets[i+1]`) marks SQL NULL. `offsets` has `rows + 1` entries.
    /// Each non-null row is decoded on demand with
    /// [`crate::decimal::Decimal::from_var_blob`] (design §5.4).
    NumericVar { offsets: &'a [u64], blob: &'a [u8] },
    /// Text-var values (declared TEXT/VARCHAR/... columns, issue
    /// #226): `offsets[i]..offsets[i+1]` bounds each row's record in
    /// `blob`; a zero-length span is SQL NULL and a non-null record
    /// is one tag byte (`0x01`) followed by the UTF-8 bytes (the
    /// empty string is the single tag byte). `offsets` has `rows + 1`
    /// entries. Decode with [`text_var_decode_at`].
    ///
    /// `dense` (round 3, #226) carries the partition's cached dense
    /// ids when the mmap pair was validated with a dense build (see
    /// [`text_var_build_dense`]): one dense id per row (sub-sliced
    /// with the offsets) plus the shared per-partition dictionary
    /// `(literal_offset, len)` entries. It is `None` for materialised
    /// pairs (UPDATE-overlay rebuilds, ALTER chunks) and for
    /// partitions past the distinct-value cap; readers then fall
    /// back to the span kernels, which stay correct for both.
    TextVar {
        offsets: &'a [u64],
        blob: &'a [u8],
        dense: Option<TextVarDense<'a>>,
    },
    /// 16-byte UUID/GUID values ([`UUID_NULL`] is null).
    Uuid(&'a [crate::uuid::Uuid]),
}

/// Tag byte prefixing every non-NULL text-var record (see
/// [`ColumnSlice::TextVar`]).
pub const TEXT_VAR_TAG: u8 = 0x01;

/// Tag byte prefixing a dictionary-reference text-var record (round 2,
/// issue #226): `[0x02][target u32 LE][len u32 LE]` — the value is the
/// string bytes of the literal record at blob offset `target`
/// (`blob[target+1 .. target+1+len]`). The per-partition local
/// dictionary is the set of first-occurrence literal records in the
/// same blob; no separate dictionary file and never the global `sym`.
pub const TEXT_VAR_REF_TAG: u8 = 0x02;

/// Byte length of one dictionary-reference text-var record.
pub const TEXT_VAR_REF_LEN: usize = 9;

/// Per-partition local-dictionary threshold (distinct values): while a
/// partition column's distinct count stays at or below this, writers
/// hash-cons repeats into [`TEXT_VAR_REF_TAG`] records; past it they
/// write literals only (Parquet dictionary-page style switch).
pub const TEXT_DICT_THRESHOLD: usize = 16_384;

/// Append one dictionary-reference record to `blob`.
pub fn text_var_encode_ref(target: u32, len: u32, blob: &mut Vec<u8>) {
    blob.push(TEXT_VAR_REF_TAG);
    blob.extend_from_slice(&target.to_le_bytes());
    blob.extend_from_slice(&len.to_le_bytes());
}

/// If `span` is a dictionary-reference record, its `(target, len)`.
pub fn text_var_ref_parts(span: &[u8]) -> Option<(u32, u32)> {
    if span.len() == TEXT_VAR_REF_LEN && span.first() == Some(&TEXT_VAR_REF_TAG) {
        let target = u32::from_le_bytes(span[1..5].try_into().ok()?);
        let len = u32::from_le_bytes(span[5..9].try_into().ok()?);
        Some((target, len))
    } else {
        None
    }
}

/// Whether `(target, len)` is exactly one whole literal in a sorted
/// literal-boundary list (see [`text_var_literal_boundaries`]): the
/// boundary at `target` exists and its string length equals `len`.
/// A reference to an interior `0x01` byte of a literal, or to a
/// literal start with a truncated/extended length, is not exact.
pub fn text_var_ref_is_exact_literal(boundaries: &[(u32, u32)], target: u32, len: u32) -> bool {
    boundaries
        .binary_search_by_key(&target, |&(t, _)| t)
        .is_ok_and(|i| boundaries[i].1 == len)
}

/// Cap on literal boundaries recorded during pair validation
/// (issue #280 speed): writers only emit references to the first
/// [`TEXT_DICT_THRESHOLD`] distinct literals, so a bounded prefix
/// covers every writer-produced reference; references past the
/// prefix (forward/corrupt/high-cardinality) defer to a binary
/// search over the complete `offsets`
/// ([`text_var_ref_exact_literal_at`]). The cap bounds the
/// validation walk's extra allocation at 512 KiB regardless of
/// partition size (measured: uncapped recording of 1M literal
/// boundaries cost ~9 ms on cold open).
pub const TEXT_VAR_BOUNDARY_PREFIX_CAP: usize = 65_536;

/// Sorted `(offset, string_len)` of every literal record in one
/// `(offsets, blob)` pair, collected by the single sequential walk
/// over `offsets` (the walk pair validation already performs).
/// `None` when the offsets themselves are structurally invalid
/// (non-monotonic/overlapping, past the blob, or unconvertible).
/// Offsets must be non-decreasing; callers that cannot guarantee
/// that get `None` rather than a silently wrong list.
#[allow(dead_code)] // uncapped collector; hot paths use the capped variant
pub fn text_var_literal_boundaries(offsets: &[u64], blob: &[u8]) -> Option<Vec<(u32, u32)>> {
    text_var_literal_boundaries_capped(offsets, blob, usize::MAX)
}

/// [`text_var_literal_boundaries`] stopping after `cap` entries
/// (the walk still validates offset structure to the end, it only
/// stops recording boundaries).
pub fn text_var_literal_boundaries_capped(
    offsets: &[u64],
    blob: &[u8],
    cap: usize,
) -> Option<Vec<(u32, u32)>> {
    let mut out: Vec<(u32, u32)> = Vec::new();
    let mut prev_hi: u64 = 0;
    for w in offsets.windows(2) {
        let (lo, hi) = (w[0], w[1]);
        if lo < prev_hi || hi < lo {
            return None;
        }
        prev_hi = hi;
        let span = blob.get(usize::try_from(lo).ok()?..usize::try_from(hi).ok()?)?;
        if span.first() == Some(&TEXT_VAR_TAG) && out.len() < cap {
            // A literal past the u32 range can never be a reference
            // target (targets are u32) but is still a valid record:
            // it simply contributes no boundary.
            if let (Ok(lo32), Ok(len32)) = (u32::try_from(lo), u32::try_from(hi - lo - 1)) {
                out.push((lo32, len32));
            }
        }
    }
    Some(out)
}

/// Whether `(target, len)` is exactly one whole literal record in
/// the pair (`offsets`, `blob`), resolved by binary-searching the
/// sorted `offsets` for a record starting at `target`. Handles
/// forward references and duplicate offsets (NULL rows share an
/// offset with the following record) by scanning every row that
/// starts at `target`. Precondition: `offsets` is non-decreasing
/// (pair validation enforces this before calling).
pub fn text_var_ref_exact_literal_at(offsets: &[u64], blob: &[u8], target: u32, len: u32) -> bool {
    let t = u64::from(target);
    let start = offsets.partition_point(|&o| o < t);
    for i in start..offsets.len() {
        if offsets[i] != t {
            break;
        }
        let Some(&hi) = offsets.get(i + 1) else {
            continue;
        };
        let Some(span) = blob.get(
            usize::try_from(t).unwrap_or(usize::MAX)..usize::try_from(hi).unwrap_or(usize::MAX),
        ) else {
            continue;
        };
        if span.first() == Some(&TEXT_VAR_TAG) && span.len().saturating_sub(1) == len as usize {
            return true;
        }
    }
    false
}

/// First row whose text-var record is malformed in one
/// `(offsets, blob)` pair, or `None` when the pair is well-formed.
/// One sequential walk over `offsets` collects the literal
/// boundaries (see [`text_var_literal_boundaries`]); a dictionary
/// reference is accepted only when `(target, len)` matches a
/// boundary exactly — pointing at an interior `0x01` byte of a
/// literal (legal U+0001 payload), at a non-literal byte, outside
/// the blob, or at a literal with the wrong length is corruption.
/// References to literals seen so far in the walk resolve against
/// the collected prefix; the rest (forward references, which no
/// writer emits but the format does not forbid) are deferred and
/// resolved against the complete `offsets` after the walk, so the
/// check costs one walk plus a binary search per deferred ref —
/// never a second pass over the blob bytes. This pair-level gate
/// is the authoritative boundary check at mmap-pair validation
/// (and, via [`text_var_build_dense`], the dense build): the
/// per-span hot-path decoders only see `(span, blob)` without
/// `offsets`, so record alignment is undecidable there in O(1),
/// and demanding a full walk per row would be a new full pass on
/// the hot read path.
pub fn text_var_pair_first_bad_row(offsets: &[u64], blob: &[u8]) -> Option<usize> {
    let mut boundaries: Vec<(u32, u32)> = Vec::new();
    let mut pending: Vec<(usize, u32, u32)> = Vec::new();
    let mut prev_hi: u64 = 0;
    for (row, w) in offsets.windows(2).enumerate() {
        let (lo, hi) = (w[0], w[1]);
        if lo < prev_hi || hi < lo {
            return Some(row);
        }
        prev_hi = hi;
        let (Ok(lo_us), Ok(hi_us)) = (usize::try_from(lo), usize::try_from(hi)) else {
            return Some(row);
        };
        let Some(span) = blob.get(lo_us..hi_us) else {
            return Some(row);
        };
        match span.first() {
            None => {}
            Some(&TEXT_VAR_TAG) => {
                // Bounded prefix (see TEXT_VAR_BOUNDARY_PREFIX_CAP):
                // past the cap, references defer to the complete-
                // offsets binary search after the walk.
                if boundaries.len() < TEXT_VAR_BOUNDARY_PREFIX_CAP {
                    if let (Ok(lo32), Ok(len32)) = (u32::try_from(lo), u32::try_from(hi - lo - 1)) {
                        boundaries.push((lo32, len32));
                    }
                }
            }
            Some(&TEXT_VAR_REF_TAG) => match text_var_ref_parts(span) {
                Some((target, len)) => {
                    if !text_var_ref_is_exact_literal(&boundaries, target, len) {
                        pending.push((row, target, len));
                    }
                }
                None => return Some(row),
            },
            Some(_) => return Some(row),
        }
    }
    for (row, target, len) in pending {
        if !text_var_ref_exact_literal_at(offsets, blob, target, len) {
            return Some(row);
        }
    }
    None
}

/// Resolve one record span against its whole `blob`: empty span =
/// NULL, literal = bytes after the tag, reference = the target
/// literal's string bytes. Any other shape is corruption. This is
/// the O(1) hot-path check (tag + in-blob bounds); exact literal
/// boundary alignment is enforced pair-wise at validation time by
/// [`text_var_pair_first_bad_row`] / [`text_var_build_dense`],
/// since alignment is undecidable from `(span, blob)` alone.
pub fn text_var_resolved_bytes<'b>(span: &'b [u8], blob: &'b [u8]) -> Result<Option<&'b [u8]>> {
    match span.split_first() {
        None => Ok(None),
        Some((&TEXT_VAR_TAG, rest)) => Ok(Some(rest)),
        Some((&TEXT_VAR_REF_TAG, _)) => {
            let (target, len) = text_var_ref_parts(span).ok_or_else(|| {
                Error::CorruptColumnFile("text-var reference record has bad length".into())
            })?;
            let t = target as usize;
            let from = blob.get(t + 1..t + 1 + len as usize).ok_or_else(|| {
                Error::CorruptColumnFile("text-var reference points outside the blob".into())
            })?;
            if blob.get(t) != Some(&TEXT_VAR_TAG) {
                Err(Error::CorruptColumnFile(
                    "text-var reference does not point at a literal record".into(),
                ))
            } else {
                Ok(Some(from))
            }
        }
        Some(_) => Err(Error::CorruptColumnFile(
            "text-var record has a bad tag byte".into(),
        )),
    }
}

/// Blob-aware decode (see [`text_var_resolved_bytes`]).
pub fn text_var_decode_at(span: &[u8], blob: &[u8]) -> Result<Option<String>> {
    match text_var_resolved_bytes(span, blob)? {
        None => Ok(None),
        Some(bytes) => std::str::from_utf8(bytes)
            .map(|s| Some(s.to_string()))
            .map_err(|_| Error::CorruptColumnFile("text-var record is not valid UTF-8".into())),
    }
}

/// Blob-aware borrowed decode (see [`text_var_resolved_bytes`]).
pub fn text_var_decode_ref_at<'b>(span: &'b [u8], blob: &'b [u8]) -> Result<Option<&'b str>> {
    match text_var_resolved_bytes(span, blob)? {
        None => Ok(None),
        Some(bytes) => std::str::from_utf8(bytes)
            .map(Some)
            .map_err(|_| Error::CorruptColumnFile("text-var record is not valid UTF-8".into())),
    }
}

/// Whether one text-var record span is well-formed against its whole
/// `blob` (literal: tag present; reference: 9-byte span pointing at an
/// in-blob literal whose bytes fit). This per-span check is O(1) and
/// cannot decide exact literal alignment (it has no `offsets`); the
/// pair-level exact-boundary gate is
/// [`text_var_pair_first_bad_row`], applied at mmap-pair validation.
/// UTF-8 of literals is checked on decode (mmap validation also walks
/// literal targets).
pub fn text_var_record_ok_at(span: &[u8], blob: &[u8]) -> bool {
    match span.first() {
        None => true,
        Some(&TEXT_VAR_TAG) => true,
        Some(&TEXT_VAR_REF_TAG) => match text_var_ref_parts(span) {
            Some((target, len)) => {
                let t = target as usize;
                blob.get(t) == Some(&TEXT_VAR_TAG) && t + 1 + len as usize <= blob.len()
            }
            None => false,
        },
        Some(_) => false,
    }
}

/// Per-partition-column local dictionary for text-var writers (round
/// 2): maps string bytes to the blob offset of their first-occurrence
/// literal record. Capped at [`TEXT_DICT_THRESHOLD`] entries; seeding
/// scans existing records in blob order and stops once full, so
/// seeding a high-cardinality partition is O(first THRESHOLD distinct
/// literals), not O(partition).
#[derive(Debug)]
pub struct TextLocalDict {
    map: std::collections::HashMap<Vec<u8>, (u32, u32)>,
}

impl TextLocalDict {
    pub fn new() -> Self {
        TextLocalDict {
            map: std::collections::HashMap::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_full(&self) -> bool {
        self.len() >= TEXT_DICT_THRESHOLD
    }

    /// `(target_offset, len)` for `bytes`, if registered.
    pub fn get(&self, bytes: &[u8]) -> Option<(u32, u32)> {
        self.map.get(bytes).copied()
    }

    /// Register `bytes` at literal blob offset `target` (no-op when
    /// already present or full).
    pub fn insert(&mut self, bytes: &[u8], target: u32) {
        if !self.is_full() && !self.map.contains_key(bytes) {
            self.map
                .insert(bytes.to_vec(), (target, bytes.len() as u32));
        }
    }

    /// Seed from existing `(offsets, blob)` records `[0, rows)`: insert
    /// each literal record's bytes in order until full. Reference
    /// records are skipped (their targets are earlier literals, which
    /// the in-order scan registers first; targets are always among the
    /// first THRESHOLD distinct literals because refs are only emitted
    /// while the registering writer was under the threshold).
    pub fn seed_from(&mut self, offsets: &[u64], blob: &[u8]) {
        if self.is_full() {
            return;
        }
        for w in offsets.windows(2) {
            if self.is_full() {
                return;
            }
            let (lo, hi) = (w[0] as usize, w[1] as usize);
            let Some(span) = blob.get(lo..hi) else {
                return;
            };
            if span.first() == Some(&TEXT_VAR_TAG) {
                self.insert(&span[1..], lo as u32);
            }
        }
    }
}

impl Default for TextLocalDict {
    fn default() -> Self {
        Self::new()
    }
}

/// Dense-id sentinel for NULL rows in a [`TextVarDense`] (round 3,
/// #226). Real dense ids are `< dict.len() <= TEXT_DENSE_MAX_DISTINCT`.
pub const TEXT_DENSE_NULL: u32 = u32::MAX;

/// Distinct-value cap for the dense build (round 3, #226): above it
/// the partition serves the span kernels instead (the dictionary-mode
/// writer threshold is [`TEXT_DICT_THRESHOLD`]; the dense cap only
/// bounds reader-side cache memory).
pub const TEXT_DENSE_MAX_DISTINCT: usize = 65_536;

/// Borrowed dense-id view of one text-var column (round 3, #226):
/// `ids[i]` is row `i`'s dense id ([`TEXT_DENSE_NULL`] for NULL) and
/// `dict[id]` is the `(blob offset of a literal record holding the
/// value, string byte length)` pair for that distinct value, so equal
/// ids mean equal strings within this partition pair. Built once per
/// (partition handle, generation, file lengths) by
/// [`text_var_build_dense`] during mmap-pair validation and cached
/// with the pair; sub-sliced alongside the offsets.
/// Hash index from distinct string bytes to dense id (round 3,
/// #226): built once with the dense cache when the dictionary's
/// total bytes are modest, so constant resolution is O(1) like the
/// global dictionary's `resolve`. `None` falls back to a linear
/// dictionary scan in [`TextVarDense::id_of`].
pub type DenseBytesIndex =
    std::collections::HashMap<Box<[u8]>, u32, std::hash::BuildHasherDefault<DenseHasher>>;

#[derive(Debug, Clone, Copy)]
pub struct TextVarDense<'a> {
    pub ids: &'a [u32],
    pub dict: &'a [(u32, u32)],
    pub index: Option<&'a DenseBytesIndex>,
    /// Round 4 (#226): shared per-partition dictionary bytes, one
    /// entry per dense id, present when the total dictionary bytes
    /// are modest (same bound as the hash index). Lets GROUP BY
    /// finalize and ORDER BY ranks resolve a dense id to its string
    /// once per distinct per partition, from an `Arc` the chunk
    /// partials can clone cheaply, instead of materialising an
    /// owned `String` per distinct per chunk.
    pub dict_bytes: Option<&'a std::sync::Arc<Vec<Box<[u8]>>>>,
}

impl<'a> TextVarDense<'a> {
    /// Resolved string bytes for dense `id` (`None` for the NULL
    /// sentinel or an out-of-range id).
    pub fn bytes_at(&self, blob: &'a [u8], id: u32) -> Option<&'a [u8]> {
        let &(target, len) = self.dict.get(id as usize)?;
        let t = target as usize;
        blob.get(t + 1..t + 1 + len as usize)
    }

    /// Dense id whose resolved bytes equal `bytes`, if any. Used
    /// once per chunk per constant, never per row.
    pub fn id_of(&self, blob: &[u8], bytes: &[u8]) -> Option<u32> {
        if let Some(index) = self.index {
            return index.get(bytes).copied();
        }
        self.dict
            .iter()
            .position(|&(t, len)| {
                let t = t as usize;
                blob.get(t + 1..t + 1 + len as usize) == Some(bytes)
            })
            .map(|i| i as u32)
    }
}

/// FxHash-style hasher for the one-time dense build (mirrors the
/// grouping hasher in `sql::exec` without depending on it from here).
#[derive(Default)]
pub struct DenseHasher {
    hash: u64,
}

impl DenseHasher {
    #[inline]
    fn add(&mut self, word: u64) {
        self.hash = (self.hash.rotate_left(5) ^ word).wrapping_mul(0x517c_c1b7_2722_0a95);
    }
}

impl std::hash::Hasher for DenseHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.hash
    }

    #[inline]
    fn write(&mut self, mut bytes: &[u8]) {
        while bytes.len() >= 8 {
            let mut buf = [0u8; 8];
            buf.copy_from_slice(&bytes[..8]);
            self.add(u64::from_le_bytes(buf));
            bytes = &bytes[8..];
        }
        if !bytes.is_empty() {
            let mut buf = [0u8; 8];
            buf[..bytes.len()].copy_from_slice(bytes);
            self.add(u64::from_le_bytes(buf));
        }
    }

    #[inline]
    fn write_u32(&mut self, n: u32) {
        self.add(u64::from(n));
    }

    #[inline]
    fn write_u64(&mut self, n: u64) {
        self.add(n);
    }

    #[inline]
    fn write_usize(&mut self, n: usize) {
        self.add(n as u64);
    }
}

/// Build dense ids + dictionary for one validated text-var pair
/// (round 3, #226). Returns `(ids, dict)` with `ids.len() == rows`
/// (`TEXT_DENSE_NULL` for NULL rows) and equal ids exactly for equal
/// resolved strings, or `None` when the distinct count exceeds
/// [`TEXT_DENSE_MAX_DISTINCT`] (callers then serve the span kernels)
/// or a span is malformed (validation has already rejected those;
/// this is defensive). Reference rows resolve through their target
/// literal (no per-row byte hashing); literal rows hash-cons by
/// resolved bytes so repeated literals (sealed/permuted blobs) still
/// share one dense id.
/// Target-offset -> dense-id map for the build: a direct array for
/// blobs small enough to index (the common dictionary-mode shape,
/// probing becomes one indexed load), a hash map above that.
struct DenseTargetMap {
    dense: Option<Vec<i32>>,
    map: std::collections::HashMap<u32, u32, std::hash::BuildHasherDefault<DenseHasher>>,
}

impl DenseTargetMap {
    fn new(blob_len: usize) -> Self {
        DenseTargetMap {
            dense: (blob_len <= 8_388_608).then(|| vec![-1i32; blob_len]),
            map: std::collections::HashMap::default(),
        }
    }

    fn get(&self, target: u32) -> Option<u32> {
        match &self.dense {
            Some(v) => v
                .get(target as usize)
                .copied()
                .filter(|&x| x >= 0)
                .map(|x| x as u32),
            None => self.map.get(&target).copied(),
        }
    }

    fn insert(&mut self, target: u32, id: u32) {
        match &mut self.dense {
            Some(v) => {
                if (target as usize) < v.len() {
                    v[target as usize] = id as i32;
                }
            }
            None => {
                self.map.insert(target, id);
            }
        }
    }
}

/// Owned dense ids + dictionary + optional hash index for one
/// text-var pair (see [`text_var_build_dense`]): the reader-side
/// cache payload validated once per (partition, generation, file
/// lengths) and stored with the mmap pair.
#[derive(Debug)]
pub struct TextVarDenseOwned {
    pub ids: Vec<u32>,
    pub dict: Vec<(u32, u32)>,
    pub index: Option<DenseBytesIndex>,
    /// Round 4 (#226): see [`TextVarDense::dict_bytes`].
    pub dict_bytes: Option<std::sync::Arc<Vec<Box<[u8]>>>>,
}

pub fn text_var_build_dense(offsets: &[u64], blob: &[u8]) -> Option<TextVarDenseOwned> {
    use std::collections::HashMap;
    use std::hash::BuildHasherDefault;
    type DenseMap<K, V> = HashMap<K, V, BuildHasherDefault<DenseHasher>>;
    let rows = offsets.len().saturating_sub(1);
    let mut ids: Vec<u32> = Vec::with_capacity(rows);
    let mut dict: Vec<(u32, u32)> = Vec::new();
    let mut by_bytes: DenseMap<&[u8], u32> = DenseMap::default();
    let mut by_target = DenseTargetMap::new(blob.len());
    // Dictionary references whose target literal has not been seen
    // yet in this walk (forward references, which no writer emits,
    // or corrupt ones): `(row, target, len)`, resolved exactly
    // against the complete `offsets` after the walk (#280).
    let mut pending_refs: Vec<(usize, u32, u32)> = Vec::new();
    for w in offsets.windows(2) {
        let (lo, hi) = (usize::try_from(w[0]).ok()?, usize::try_from(w[1]).ok()?);
        if lo == hi {
            ids.push(TEXT_DENSE_NULL);
            continue;
        }
        let span = blob.get(lo..hi)?;
        if let Some((target, len)) = text_var_ref_parts(span) {
            if let Some(id) = by_target.get(target) {
                // Exact-boundary check (#280): a reference to a
                // known literal start must claim that literal's
                // whole length, not a truncation/extension of it.
                if dict.get(id as usize).is_none_or(|&(_, dlen)| dlen != len) {
                    return None;
                }
                ids.push(id);
                continue;
            }
            pending_refs.push((ids.len(), target, len));
            let t = target as usize;
            if blob.get(t) != Some(&TEXT_VAR_TAG) {
                return None;
            }
            let bytes = blob.get(t + 1..t + 1 + len as usize)?;
            let id = match by_bytes.get(bytes) {
                Some(&id) => id,
                None => {
                    if dict.len() >= TEXT_DENSE_MAX_DISTINCT {
                        return None;
                    }
                    let id = dict.len() as u32;
                    dict.push((target, len));
                    by_bytes.insert(bytes, id);
                    id
                }
            };
            by_target.insert(target, id);
            ids.push(id);
        } else {
            if span.first() != Some(&TEXT_VAR_TAG) || lo > u32::MAX as usize {
                return None;
            }
            let bytes = &span[1..];
            let id = match by_bytes.get(bytes) {
                Some(&id) => id,
                None => {
                    if dict.len() >= TEXT_DENSE_MAX_DISTINCT {
                        return None;
                    }
                    let id = dict.len() as u32;
                    dict.push((lo as u32, bytes.len() as u32));
                    by_bytes.insert(bytes, id);
                    id
                }
            };
            by_target.insert(lo as u32, id);
            ids.push(id);
        }
    }
    // Resolve deferred references (#280): each must name exactly
    // one whole literal record in the complete pair — an interior
    // `0x01` byte of a literal, a non-literal byte, an out-of-blob
    // target, or a truncated/extended length aborts the build
    // (pair validation refuses such a file outright; this keeps
    // direct callers honest too). Exact forward references remap
    // to the canonical id of their literal's bytes.
    for (row, target, len) in pending_refs {
        if !text_var_ref_exact_literal_at(offsets, blob, target, len) {
            return None;
        }
        let t = target as usize;
        let bytes = blob.get(t + 1..t + 1 + len as usize)?;
        ids[row] = *by_bytes.get(bytes)?;
    }
    // Hash index for O(1) constant resolution, bounded so a
    // partition of few-but-huge distinct values cannot blow memory.
    let total_bytes: u64 = dict.iter().map(|&(_, len)| u64::from(len)).sum();
    let index = (total_bytes <= 8 * 1024 * 1024).then(|| {
        let mut index: DenseBytesIndex = DenseBytesIndex::default();
        index.reserve(dict.len());
        for (id, &(t, len)) in dict.iter().enumerate() {
            let t = t as usize;
            if let Some(bytes) = blob.get(t + 1..t + 1 + len as usize) {
                index.insert(Box::from(bytes), id as u32);
            }
        }
        index
    });
    // Round 4 (#226): shared dictionary bytes under the same bound,
    // one `Box<[u8]>` per dense id in id order. Built once with the
    // cache (the index build above already copies the same bytes).
    let dict_bytes = (total_bytes <= 8 * 1024 * 1024).then(|| {
        let v: Vec<Box<[u8]>> = dict
            .iter()
            .map(|&(t, len)| {
                let t = t as usize;
                Box::from(blob.get(t + 1..t + 1 + len as usize).unwrap_or(&[]))
            })
            .collect();
        std::sync::Arc::new(v)
    });
    Some(TextVarDenseOwned {
        ids,
        dict,
        index,
        dict_bytes,
    })
}

/// Append one text-var record for `value` to `blob` (`None` appends
/// nothing: NULL is the zero-length span). The caller pushes the new
/// `blob.len()` as the row's closing offset.
pub fn text_var_encode(value: Option<&str>, blob: &mut Vec<u8>) {
    if let Some(s) = value {
        blob.push(TEXT_VAR_TAG);
        blob.extend_from_slice(s.as_bytes());
    }
}

/// Decode one text-var record span: empty span = NULL, `[0x01] +
/// bytes` = the string. Any other shape is corruption, never a
/// silent NULL.
pub fn text_var_decode(span: &[u8]) -> Result<Option<String>> {
    match span.split_first() {
        None => Ok(None),
        Some((&TEXT_VAR_TAG, rest)) => match std::str::from_utf8(rest) {
            Ok(s) => Ok(Some(s.to_string())),
            Err(_) => Err(Error::CorruptColumnFile(
                "text-var record is not valid UTF-8".into(),
            )),
        },
        Some(_) => Err(Error::CorruptColumnFile(
            "text-var record has a bad tag byte".into(),
        )),
    }
}

impl<'a> ColumnSlice<'a> {
    /// The column type.
    pub fn column_type(&self) -> ColumnType {
        match self {
            ColumnSlice::Bool(_) => ColumnType::Bool,
            ColumnSlice::Short(_) => ColumnType::Short,
            ColumnSlice::Int(_) => ColumnType::Int,
            ColumnSlice::Long(_) => ColumnType::Long,
            ColumnSlice::Real(_) => ColumnType::Real,
            ColumnSlice::Float(_) => ColumnType::Float,
            ColumnSlice::Symbol(_) | ColumnSlice::TextVar { .. } => ColumnType::Symbol,
            ColumnSlice::Timestamp(_) => ColumnType::Timestamp,
            ColumnSlice::Numeric8 { .. }
            | ColumnSlice::Numeric16 { .. }
            | ColumnSlice::NumericVar { .. } => ColumnType::Numeric,
            ColumnSlice::Uuid(_) => ColumnType::Uuid,
        }
    }

    /// Arithmetic scale of a numeric slice (typmod scale); `0` for
    /// non-numeric slices and for the variable tier (its scale is
    /// carried per record).
    pub fn scale(&self) -> i32 {
        match self {
            ColumnSlice::Numeric8 { scale, .. } | ColumnSlice::Numeric16 { scale, .. } => *scale,
            _ => 0,
        }
    }

    /// Number of rows.
    pub fn len(&self) -> usize {
        match self {
            ColumnSlice::Bool(v) => v.len(),
            ColumnSlice::Short(v) => v.len(),
            ColumnSlice::Int(v) => v.len(),
            ColumnSlice::Long(v) => v.len(),
            ColumnSlice::Real(v) => v.len(),
            ColumnSlice::Float(v) => v.len(),
            ColumnSlice::Symbol(v) => v.len(),
            ColumnSlice::Timestamp(v) => v.len(),
            ColumnSlice::Numeric8 { coeff, .. } => coeff.len(),
            ColumnSlice::Numeric16 { coeff, .. } => coeff.len(),
            ColumnSlice::NumericVar { offsets, .. } => offsets.len().saturating_sub(1),
            ColumnSlice::TextVar { offsets, .. } => offsets.len().saturating_sub(1),
            ColumnSlice::Uuid(v) => v.len(),
        }
    }

    /// Whether the column has zero rows.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bool_storage_sentinel_is_backward_compatible() {
        // Data written before NULL booleans existed contains only 0/1 bytes.
        // Those must decode exactly as before; only the new byte 2 is NULL.
        assert_eq!(bool_from_stored(0), Some(false));
        assert_eq!(bool_from_stored(1), Some(true));
        assert_eq!(bool_from_stored(BOOL_NULL), None);
        assert_eq!(bool_from_stored(3), None, "out-of-range bytes are NULL");
        assert_eq!(bool_to_stored(Some(false)), 0);
        assert_eq!(bool_to_stored(Some(true)), 1);
        assert_eq!(bool_to_stored(None), BOOL_NULL);
        for v in [None, Some(false), Some(true)] {
            assert_eq!(bool_from_stored(bool_to_stored(v)), v);
        }
        // The marker bump is what makes an older binary refuse a directory
        // that can hold the new sentinel (old builds understand at most v2).
        assert_eq!(DISK_FORMAT_VERSION, 12);
        assert!(disk_format_marker_line().contains(&format!("FORMAT-{DISK_FORMAT_VERSION}")));
    }

    #[test]
    fn text_var_ref_records_round_trip_and_seed() {
        // Literal, then a reference to it, then the empty string and
        // NULL: blob-aware decode resolves all four shapes.
        let mut blob: Vec<u8> = Vec::new();
        text_var_encode(Some("hello"), &mut blob);
        let first = blob.len();
        text_var_encode_ref(0, 5, &mut blob);
        text_var_encode(Some(""), &mut blob);
        let spans: Vec<&[u8]> = vec![
            &blob[0..first],
            &blob[first..first + TEXT_VAR_REF_LEN],
            &blob[first + TEXT_VAR_REF_LEN..],
            &[],
        ];
        assert_eq!(
            text_var_decode_at(spans[0], &blob).unwrap(),
            Some("hello".into())
        );
        assert_eq!(
            text_var_decode_at(spans[1], &blob).unwrap(),
            Some("hello".into())
        );
        assert_eq!(
            text_var_decode_at(spans[2], &blob).unwrap(),
            Some(String::new())
        );
        assert_eq!(text_var_decode_at(spans[3], &blob).unwrap(), None);
        // record_ok_at: ref to the literal is fine; ref past the blob
        // and a bad tag are not.
        assert!(text_var_record_ok_at(spans[1], &blob));
        let bad_ref = [TEXT_VAR_REF_TAG, 0xff, 0xff, 0xff, 0xff, 1, 0, 0, 0];
        assert!(!text_var_record_ok_at(&bad_ref, &blob));
        assert!(!text_var_record_ok_at(&[0x7f], &blob));
        assert!(text_var_decode_at(&bad_ref, &blob).is_err());
        // Span-only decode (patch-cell context) rejects references.
        assert!(text_var_decode(spans[1]).is_err());
        // Seeding registers literal targets in order and caps at the
        // threshold: build offsets over the three records above.
        let offsets = vec![
            0u64,
            first as u64,
            (first + TEXT_VAR_REF_LEN) as u64,
            blob.len() as u64,
        ];
        let mut dict = TextLocalDict::new();
        dict.seed_from(&offsets, &blob);
        assert_eq!(dict.get(b"hello"), Some((0, 5)));
        assert_eq!(dict.get(b""), Some(((first + TEXT_VAR_REF_LEN) as u32, 0)));
        assert_eq!(dict.get(b"absent"), None);
    }

    #[test]
    fn text_var_dense_build_merges_refs_literals_and_nulls() {
        // Rounds 3 (#226): dense ids are equal exactly for equal
        // resolved strings across literal, reference and repeated
        // literal rows; NULL is the sentinel; the cap aborts (None).
        let mut blob: Vec<u8> = Vec::new();
        let mut offsets: Vec<u64> = vec![0];
        let mut row = |rec: &[u8]| {
            blob.extend_from_slice(rec);
            offsets.push(blob.len() as u64);
        };
        let lit = |s: &str| -> Vec<u8> {
            let mut v = vec![TEXT_VAR_TAG];
            v.extend_from_slice(s.as_bytes());
            v
        };
        row(&lit("hello")); // id 0 (literal)
        let mut r = vec![TEXT_VAR_REF_TAG];
        r.extend_from_slice(&0u32.to_le_bytes());
        r.extend_from_slice(&5u32.to_le_bytes());
        row(&r); // ref to "hello" -> id 0
        row(&lit("hello")); // repeated literal bytes -> id 0
        row(&lit("")); // empty string -> id 1
        row(&[]); // NULL -> sentinel
        row(&lit("world")); // id 2
        let owned = text_var_build_dense(&offsets, &blob).expect("dense build");
        let (ids, dict, index) = (&owned.ids, &owned.dict, &owned.index);
        assert_eq!(owned.ids, vec![0, 0, 0, 1, TEXT_DENSE_NULL, 2]);
        assert_eq!(owned.dict.len(), 3);
        assert!(owned.index.is_some(), "small dictionary gets a hash index");
        let dense = TextVarDense {
            ids,
            dict,
            index: index.as_ref(),
            dict_bytes: owned.dict_bytes.as_ref(),
        };
        assert_eq!(
            owned.dict_bytes.as_ref().map(|v| v.len()).unwrap(),
            3,
            "small dictionary gets shared dictionary bytes"
        );
        assert_eq!(dense.bytes_at(&blob, 0), Some(&b"hello"[..]));
        assert_eq!(dense.bytes_at(&blob, 1), Some(&b""[..]));
        assert_eq!(dense.bytes_at(&blob, TEXT_DENSE_NULL), None);
        assert_eq!(dense.id_of(&blob, b"world"), Some(2));
        assert_eq!(dense.id_of(&blob, b"absent"), None);
        // Cap: more distinct values than TEXT_DENSE_MAX_DISTINCT
        // aborts the build (negative control for the cap branch).
        let mut blob2: Vec<u8> = Vec::new();
        let mut off2: Vec<u64> = vec![0];
        for i in 0..(TEXT_DENSE_MAX_DISTINCT + 1) {
            blob2.push(TEXT_VAR_TAG);
            blob2.extend_from_slice(format!("v{i}").as_bytes());
            off2.push(blob2.len() as u64);
        }
        assert!(text_var_build_dense(&off2, &blob2).is_none());
        // Malformed span (bad tag) aborts rather than misassigning.
        assert!(text_var_build_dense(&[0, 1], &[0x7f]).is_none());
    }

    #[test]
    fn text_var_pair_validation_rejects_interior_literal_refs() {
        // Issue #280: a literal payload may legally contain an
        // interior 0x01 byte (U+0001). A dictionary reference whose
        // (target, len) lands on that interior byte — or on any
        // non-boundary / wrong-length target — must be refused by
        // the pair-level walk, while exact whole-literal references
        // (backward and forward) pass. N = cases examined below.
        let lit = |s: &str| -> Vec<u8> {
            let mut v = vec![TEXT_VAR_TAG];
            v.extend_from_slice(s.as_bytes());
            v
        };
        let refr = |target: u32, len: u32| -> Vec<u8> {
            let mut v = vec![TEXT_VAR_REF_TAG];
            v.extend_from_slice(&target.to_le_bytes());
            v.extend_from_slice(&len.to_le_bytes());
            v
        };
        let build = |rows: &[Vec<u8>]| -> (Vec<u64>, Vec<u8>) {
            let mut blob: Vec<u8> = Vec::new();
            let mut offsets: Vec<u64> = vec![0];
            for r in rows {
                blob.extend_from_slice(r);
                offsets.push(blob.len() as u64);
            }
            (offsets, blob)
        };
        // Layout A: literal "a\x01b" at 0 (4 bytes, interior 0x01 at
        // offset 2), literal "b" at 4 (2 bytes, record 1), then the
        // reference under test as record 2.
        let base = |last: Vec<u8>| build(&[lit("a\u{1}b"), lit("b"), last]);
        let mut cases = 0usize;
        let mut expect_ok = |rows: (Vec<u64>, Vec<u8>), want: Option<usize>| {
            cases += 1;
            assert_eq!(
                text_var_pair_first_bad_row(&rows.0, &rows.1),
                want,
                "case {cases}: offsets={:?} blob={:02x?}",
                rows.0,
                rows.1
            );
        };
        // Controls that must PASS (the check can say yes):
        expect_ok(base(refr(0, 3)), None); // exact whole "a\x01b"
        expect_ok(base(refr(4, 1)), None); // exact whole "b"
        expect_ok(build(&[lit("hello"), refr(0, 5)]), None);
        expect_ok(build(&[lit(""), refr(0, 0)]), None); // empty literal
        expect_ok(build(&[lit("x"), vec![]]), None); // NULL row
                                                     // Forward reference: ref record first, its literal later.
        expect_ok(build(&[refr(9, 2), lit("hi")]), None);
        // Attacks that must FAIL at the ref row (row 2 in layout A):
        expect_ok(base(refr(2, 1)), Some(2)); // interior 0x01 of "a\x01b" (#280)
        expect_ok(base(refr(2, 2)), Some(2)); // interior, longer claim
        expect_ok(base(refr(1, 1)), Some(2)); // non-0x01 byte ('a')
        expect_ok(base(refr(3, 1)), Some(2)); // non-0x01 byte ('b')
        expect_ok(base(refr(0, 1)), Some(2)); // exact start, truncated len
        expect_ok(base(refr(0, 4)), Some(2)); // exact start, extended len
        expect_ok(base(refr(4, 2)), Some(2)); // exact start, extended len
        expect_ok(base(refr(6, 3)), Some(2)); // target is the ref record itself
        expect_ok(base(refr(0x00FF_FFF0, 1)), Some(2)); // outside the blob
        expect_ok(base(refr(5, 9)), Some(2)); // literal start, len past blob end
                                              // Malformed shapes in the walk itself:
        expect_ok(build(&[vec![0x7f]]), Some(0)); // bad tag
        expect_ok(build(&[lit("x"), vec![TEXT_VAR_REF_TAG, 1, 2]]), Some(1)); // short ref
        eprintln!("text_var_pair_validation cases examined: N={cases}");
        assert_eq!(cases, 18);

        // The dense build refuses the same attacks and accepts the
        // exact/forward controls (negative + positive pair).
        let (off, blob) = base(refr(2, 1));
        assert!(text_var_build_dense(&off, &blob).is_none(), "interior ref");
        let (off, blob) = base(refr(0, 1));
        assert!(text_var_build_dense(&off, &blob).is_none(), "truncated len");
        let (off, blob) = base(refr(1, 1));
        assert!(
            text_var_build_dense(&off, &blob).is_none(),
            "non-literal byte"
        );
        let (off, blob) = base(refr(0x00FF_FFF0, 1));
        assert!(text_var_build_dense(&off, &blob).is_none(), "outside blob");
        let (off, blob) = base(refr(0, 3));
        let owned = text_var_build_dense(&off, &blob).expect("exact ref dense");
        assert_eq!(owned.ids, vec![0, 1, 0], "exact ref shares the literal id");
        // Forward exact ref: ids still merge with the later literal.
        let (off, blob) = build(&[refr(9, 2), lit("hi")]);
        let owned = text_var_build_dense(&off, &blob).expect("forward ref dense");
        assert_eq!(owned.ids, vec![0, 0]);
        // Boundaries helper agrees on layout A.
        let (off, blob) = base(refr(0, 3));
        let boundaries = text_var_literal_boundaries(&off, &blob).expect("boundaries");
        assert_eq!(boundaries, vec![(0, 3), (4, 1)]);
        assert!(text_var_ref_is_exact_literal(&boundaries, 0, 3));
        assert!(!text_var_ref_is_exact_literal(&boundaries, 2, 1));
        assert!(!text_var_ref_is_exact_literal(&boundaries, 0, 1));
        assert!(text_var_literal_boundaries(&[0, 3, 2], &blob).is_none());
    }

    #[test]
    fn date_parse_and_format_round_trip() {
        let d = Date::parse("2026.12.11").expect("valid date");
        assert_eq!(d.to_string(), "2026.12.11");
        assert_eq!((d.year(), d.month(), d.day()), (2026, 12, 11));
        assert!(matches!(Date::new(2026, 2, 29), Err(Error::InvalidDate(s)) if s == "2026.02.29"));
        assert!(Date::new(2024, 2, 29).is_ok(), "2024 is a leap year");
        assert!(Date::parse("2026-12-11").is_err());
        assert!(Date::parse("2026.13.01").is_err());
        assert!(Date::parse("2026.12.32").is_err());
        assert!(Date::parse("extra").is_err());
        assert!(Date::new(2026, 0, 10).is_err());
        assert!(Date::new(2026, 1, 0).is_err());
    }

    #[test]
    fn column_type_parse_and_width() {
        for (text, ty, width) in [
            ("bool", ColumnType::Bool, 1),
            ("smallint", ColumnType::Short, 2),
            ("integer", ColumnType::Int, 4),
            ("long", ColumnType::Long, 8),
            ("real", ColumnType::Real, 4),
            ("float", ColumnType::Float, 8),
            ("symbol", ColumnType::Symbol, 4),
            ("timestamp", ColumnType::Timestamp, 8),
            ("uuid", ColumnType::Uuid, 16),
        ] {
            assert_eq!(ColumnType::parse(text).expect("known type"), ty);
            assert_eq!(ty.as_str(), text);
            assert_eq!(ty.to_string(), text);
            // Width is a property of the definition now (design §4.1).
            let def = ColumnDef::new("c", ty).expect("col");
            assert_eq!(def.width(), width, "{text}");
            assert_eq!(def.fixed_width(), Some(width), "{text}");
            assert_eq!(def.precision(), None);
            assert_eq!(def.scale(), 0);
        }
        // Declared Symbol types (varchar/text/json/...)
        // through the .schema parser with their typmod marker,
        // while genuinely unknown type names still error.
        assert_eq!(
            ColumnType::parse_with_typmod("varchar").expect("declared varchar"),
            (ColumnType::Symbol, SYMBOL_VARCHAR_TYPMOD)
        );
        assert_eq!(
            ColumnType::parse_with_typmod("text").expect("declared text"),
            (ColumnType::Symbol, SYMBOL_TEXT_TYPMOD)
        );
        assert!(ColumnType::parse("no_such_type").is_err());
        // `guid` is an accepted type-name alias that normalises to `uuid`.
        assert_eq!(
            ColumnType::parse("guid").expect("guid alias"),
            ColumnType::Uuid
        );
        assert_eq!(ColumnType::Uuid.as_str(), "uuid");
        assert_eq!(UUID_NULL, crate::uuid::Uuid::from_bytes([0u8; 16]));
        assert_eq!(LONG_NULL, i64::MIN);
        assert_eq!(TIMESTAMP_NULL, i64::MIN);
        assert!(FLOAT_NULL.is_nan());
        assert_eq!(SYMBOL_NULL, u32::MAX);
        assert_eq!(SHORT_NULL, i16::MIN);
        assert_eq!(INT_NULL, i32::MIN);
        assert_eq!(REAL_NULL_BITS, 0x7fc0_0000);
        assert!(REAL_NULL.is_nan());
        assert_eq!(REAL_NULL.to_bits(), REAL_NULL_BITS);
    }

    #[test]
    fn checked_int_range_rejects_minimum_and_overflow() {
        // Design §5.1: the type minimum is the NULL sentinel, so a
        // genuine minimum on a value-bearing write path is `22003`,
        // never a silent NULL; NULL inputs never reach these helpers.
        assert_eq!(checked_short(7).expect("in range"), 7);
        assert_eq!(checked_short(-32767).expect("above min"), -32767);
        assert_eq!(checked_short(32767).expect("max"), 32767);
        for bad in [i16::MIN as i64, -32769, 32768] {
            assert!(
                matches!(checked_short(bad), Err(Error::Overflow(ref m)) if m.contains("smallint out of range")),
                "short {bad} must overflow, got {:?}",
                checked_short(bad)
            );
        }
        assert_eq!(checked_int(-2147483647).expect("above min"), -2147483647);
        assert_eq!(checked_int(2147483647).expect("max"), 2147483647);
        for bad in [i32::MIN as i64, 2147483648, i64::MIN] {
            assert!(
                matches!(checked_int(bad), Err(Error::Overflow(ref m)) if m.contains("integer out of range")),
                "int {bad} must overflow, got {:?}",
                checked_int(bad)
            );
        }
        assert_eq!(checked_long(i64::MAX).expect("max"), i64::MAX);
        assert_eq!(
            checked_long(-9223372036854775807).expect("above min"),
            -9223372036854775807
        );
        assert!(
            matches!(checked_long(i64::MIN), Err(Error::Overflow(ref m)) if m.contains("bigint out of range")),
            "long minimum must overflow"
        );
    }

    #[test]
    fn numeric_typmod_encoding_round_trip() {
        // PostgreSQL encoding: ((p << 16) | (s as u16)) + 4.
        assert_eq!(encode_numeric_typmod(10, 2), 655_366);
        assert_eq!(encode_numeric_typmod(10, -3), 720_897);
        assert_eq!(encode_numeric_typmod(1, 0), 65_540);
        for (p, s) in [
            (10u16, 2i16),
            (10, -3),
            (1, 0),
            (1000, 1000),
            (1000, -1000),
            (38, 0),
        ] {
            let tm = encode_numeric_typmod(p, s);
            assert_eq!(numeric_precision(tm), Some(p), "typmod {tm}");
            assert_eq!(numeric_scale(tm), s, "typmod {tm}");
            assert!(validate_numeric_typmod(p, s));
        }
        assert_eq!(numeric_precision(NUMERIC_UNCONSTRAINED), None);
        assert_eq!(numeric_scale(NUMERIC_UNCONSTRAINED), 0);
        assert!(!validate_numeric_typmod(0, 0));
        assert!(!validate_numeric_typmod(1001, 0));
        assert!(!validate_numeric_typmod(10, 1001));
        assert!(!validate_numeric_typmod(10, -1001));
    }

    #[test]
    fn numeric_column_width_tiers() {
        let width_of = |token: &str| {
            let (ty, tm) = ColumnType::parse_with_typmod(token).expect("token");
            let mut def = ColumnDef::new("n", ty).expect("col");
            def.typmod = tm;
            (
                def.width(),
                def.precision(),
                def.scale(),
                def.is_variable_numeric(),
            )
        };
        // F8 tier (p <= 18) and F16 tier (19..=38), design §5.2.
        assert_eq!(width_of("numeric(10,2)"), (8, Some(10), 2, false));
        assert_eq!(width_of("numeric(18,0)"), (8, Some(18), 0, false));
        assert_eq!(width_of("numeric(19,0)"), (16, Some(19), 0, false));
        assert_eq!(width_of("numeric(38,5)"), (16, Some(38), 5, false));
        // Variable tier: p > 38 and unconstrained have no fixed width.
        assert_eq!(width_of("numeric(39,0)"), (0, Some(39), 0, true));
        assert_eq!(width_of("numeric"), (0, None, 0, true));
        // Omitted scale defaults to 0 (PG rule).
        assert_eq!(width_of("numeric(12)"), (8, Some(12), 0, false));
    }

    #[test]
    fn numeric_typmod_malformed_rejected() {
        for bad in [
            "numeric(0,2)",
            "numeric(1001,2)",
            "numeric(10,1001)",
            "numeric(10,-1001)",
            "numeric(x)",
            "numeric(10,x)",
            "numeric(10,2,3)",
            "numeric()",
            "numeric(10,)",
            "numeric(,2)",
            "numeric(10",
            "long(8)",
            "smallint(2)",
        ] {
            assert!(
                matches!(
                    ColumnType::parse_with_typmod(bad),
                    Err(Error::InvalidColumnType(_))
                ),
                "{bad:?} should be InvalidColumnType"
            );
            assert!(
                parse_schema_text(&format!("n:{bad}\n")).is_err(),
                "{bad:?} in .schema should be rejected"
            );
        }
        for good in ["numeric", "numeric(10)", "numeric(10,2)", "numeric(10,-3)"] {
            let (ty, _) = ColumnType::parse_with_typmod(good).expect("good token");
            assert_eq!(ty, ColumnType::Numeric, "{good}");
        }
    }

    #[test]
    fn schema_v21_numeric_and_new_type_tokens_round_trip() {
        // Hand-written v2.1 lines (design §4.2): constrained and
        // unconstrained numeric, plus the new fixed-width tokens.
        let parsed = parse_schema_file_text(
            "#table 9\n#version 2\n\
             a:smallint#1:default=h7\n\
             b:integer#2:default=i-42\n\
             c:real#3:default=r1.5\n\
             d:numeric(10,2)#4\n\
             e:numeric#5\n\
             f:numeric(12,-3)#6\n\
             g:uuid#7\n\
             h:uuid#8:default=u3f2504e0-4f89-11d3-9a0c-0305e82c3301\n",
        )
        .expect("v2.1 parse");
        let cols = &parsed.columns;
        assert_eq!(cols[0].ty, ColumnType::Short);
        assert_eq!(cols[0].default, Some(ColumnDefault::Short(7)));
        assert_eq!(cols[1].ty, ColumnType::Int);
        assert_eq!(cols[1].default, Some(ColumnDefault::Int(-42)));
        assert_eq!(cols[2].ty, ColumnType::Real);
        assert_eq!(cols[2].default, Some(ColumnDefault::Real(1.5)));
        assert_eq!(cols[3].ty, ColumnType::Numeric);
        assert_eq!(cols[3].typmod, encode_numeric_typmod(10, 2));
        assert_eq!(cols[3].precision(), Some(10));
        assert_eq!(cols[3].scale(), 2);
        assert_eq!(cols[3].width(), 8);
        assert_eq!(cols[4].ty, ColumnType::Numeric);
        assert_eq!(cols[4].typmod, NUMERIC_UNCONSTRAINED);
        assert_eq!(cols[5].precision(), Some(12));
        assert_eq!(cols[5].scale(), -3);
        assert_eq!(cols[6].ty, ColumnType::Uuid);
        assert_eq!(cols[6].width(), 16);
        assert_eq!(
            cols[7].default,
            Some(ColumnDefault::Uuid(
                crate::uuid::Uuid::parse("3f2504e0-4f89-11d3-9a0c-0305e82c3301").unwrap()
            ))
        );
        // Rendering reproduces the v2.1 tokens.
        let text = format_schema(cols);
        assert!(text.contains("a:smallint#1:default=h7\n"), "{text:?}");
        assert!(text.contains("b:integer#2:default=i-42\n"), "{text:?}");
        assert!(text.contains("c:real#3:default=r1.5\n"), "{text:?}");
        assert!(text.contains("d:numeric(10,2)#4\n"), "{text:?}");
        assert!(text.contains("e:numeric#5\n"), "{text:?}");
        assert!(text.contains("f:numeric(12,-3)#6\n"), "{text:?}");
        assert!(text.contains("g:uuid#7\n"), "{text:?}");
        assert!(
            text.contains("h:uuid#8:default=u3f2504e0-4f89-11d3-9a0c-0305e82c3301\n"),
            "{text:?}"
        );
        assert_eq!(parse_schema_text(&text).expect("reparse"), *cols);
        // The all-zero sentinel cannot be a column default.
        assert!(
            parse_schema_text("g:uuid#7:default=u00000000-0000-0000-0000-000000000000\n").is_err()
        );
    }

    #[test]
    fn schema_typmod_discipline_rejected() {
        // A typmod on a non-numeric column, and out-of-range typmods
        // smuggled in any other way, are invalid schemas.
        let mut def = ColumnDef::new("n", ColumnType::Long).expect("col");
        def.typmod = encode_numeric_typmod(10, 2);
        assert!(validate_schema(std::slice::from_ref(&def)).is_err());
        let mut def = ColumnDef::new("n", ColumnType::Numeric).expect("col");
        def.typmod = encode_numeric_typmod(0, 0);
        assert!(validate_schema(std::slice::from_ref(&def)).is_err());
        let mut def = ColumnDef::new("n", ColumnType::Numeric).expect("col");
        def.typmod = -7;
        assert!(validate_schema(std::slice::from_ref(&def)).is_err());
        // Sentinel-valued defaults for the new int types are rejected.
        let schema = vec![col_with(
            "s",
            ColumnType::Short,
            1,
            Some(ColumnDefault::Short(SHORT_NULL)),
        )];
        assert!(validate_schema(&schema).is_err(), "short sentinel default");
        let schema = vec![col_with(
            "i",
            ColumnType::Int,
            1,
            Some(ColumnDefault::Int(INT_NULL)),
        )];
        assert!(validate_schema(&schema).is_err(), "int sentinel default");
        // Mismatched new-type defaults are rejected by the type check.
        let schema = vec![col_with(
            "s",
            ColumnType::Short,
            1,
            Some(ColumnDefault::Long(3)),
        )];
        assert!(
            validate_schema(&schema).is_err(),
            "long default on short column"
        );
    }

    #[test]
    fn name_validation_rejects_traversal_and_reserved() {
        for bad in [
            "",
            ".schema",
            "..",
            "../evil",
            "a/b",
            "a\\b",
            "a:b",
            "con",
            "CON.txt",
            "a b",
            "trailing.",
        ] {
            assert!(validate_name(bad).is_err(), "{bad:?} should be rejected");
        }
        for good in ["trades", "px", "col_1", "a-b", "a.b"] {
            assert!(validate_name(good).is_ok(), "{good:?} should be accepted");
        }
    }

    #[test]
    fn validate_name_rejects_names_too_long_after_escaping() {
        // 250 chars with 50 dots escapes to 350 bytes > NAME_MAX (255):
        // must be a clear name error at validation time, not an IO
        // "file name too long" at first write.
        let mut dotted = String::new();
        for i in 0..50 {
            dotted.push_str(&format!("{}a.", i % 10));
        }
        dotted.push_str(&"x".repeat(100));
        assert_eq!(dotted.len(), 250);
        let err = validate_name(&dotted).unwrap_err().to_string();
        assert!(
            err.contains("too long"),
            "over-limit escaped name must produce a clear length error, got: {err}"
        );
        // #581: the bound is NAME_MAX minus the longest derived
        // suffix, not NAME_MAX itself. A 250-char undotted name was
        // accepted before and then failed part-way through derived
        // file creation; it is now rejected up front.
        assert!(validate_name(&"a".repeat(250)).is_err());
        // Exactly at the bound stays legal; one byte over does not.
        assert_eq!(MAX_FILE_STEM_LEN, 208);
        assert!(validate_name(&"a".repeat(MAX_FILE_STEM_LEN)).is_ok());
        assert!(validate_name(&"a".repeat(MAX_FILE_STEM_LEN + 1)).is_err());
        // The bound is on the escaped stem: dots expand 1 -> 3 bytes.
        // 160 letters + 16 dots escape to 160 + 48 = 208 bytes.
        let mut at_bound = "a".repeat(144);
        for _ in 0..16 {
            at_bound.push_str(".a");
        }
        assert_eq!(FileStem::from_identifier(&at_bound).len(), 208);
        assert!(
            validate_name(&at_bound).is_ok(),
            "escaped stem at bound is legal"
        );
        let over_bound = format!("{at_bound}a");
        assert_eq!(FileStem::from_identifier(&over_bound).len(), 209);
        assert!(
            validate_name(&over_bound).is_err(),
            "escaped stem over bound is rejected"
        );
    }

    #[test]
    fn maximal_stem_leaves_room_for_every_derived_name_581() {
        // #581 negative-control guard: with a stem at the maximum
        // legal length, EVERY derived file name shape the engine
        // builds from a stem must still fit NAME_MAX (255), with
        // dynamic numbers at their type maxima (txid/nonce/counter
        // u64 = 20 digits, pid u32 = 10, epoch-millis stamp in the
        // u64 range = 20). If a wider derived shape is ever added,
        // MAX_DERIVED_NAME_OVERHEAD must grow with it.
        let stem = "a".repeat(MAX_FILE_STEM_LEN);
        let derived = [
            // `.seg-{txid}--{stem}` (+ `~var` blob half)
            format!(".seg-{txid}--{stem}", txid = u64::MAX),
            format!(".seg-{txid}--{stem}~var", txid = u64::MAX),
            // `.varmerge-{txid}--{stem}.redo` marker and the
            // `partition/segment.rs` offset-staging twin (no `.redo`)
            format!(".varmerge-{txid}--{stem}.redo", txid = u64::MAX),
            format!(".varmerge-{txid}--{stem}", txid = u64::MAX),
            // DROP marker / trash generation / marker staging
            // (#581 round 2: escaped stem, not hex — at type maxima
            // the trash shape is 12+208+1+10+1+20 = 252 bytes)
            format!(".drop-{stem}"),
            format!(".drop-{stem}.tmp"),
            format!(".drop-trash-{stem}-{pid}-{n}", pid = u32::MAX, n = u64::MAX),
            // table constraint sidecar + staging
            format!("{stem}.constraints"),
            format!("{stem}.constraints.tmp"),
            // schema-alter rollback staging on a `.cluster` file
            format!("{stem}.cluster.rollback-tmp"),
            // compressed container staging: with_extension("cz-tmp-{pid}-{nonce}") on `{stem}.cz`
            format!(
                "{stem}.cz-tmp-{pid}-{nonce}",
                pid = u32::MAX,
                nonce = u64::MAX
            ),
            // table durable record staging via write_atomic_file
            format!("{stem}.durable.tmp-{pid}-{n}", pid = u32::MAX, n = u64::MAX),
            // recovery quarantine of a variable blob (the widest shape)
            format!(
                "{stem}~var.quarantine-{pid}-{stamp}",
                pid = u32::MAX,
                stamp = u64::MAX
            ),
            // repair staging of a variable blob
            format!(".repair-{stem}~var.tmp"),
            // static suffixes / staging names
            format!("{stem}.gidx"),
            format!("{stem}.gidx.tmp"),
            format!("{stem}.parted"),
            format!("{stem}.parted.tmp"),
            format!("{stem}.sidx"),
            format!("{stem}.sidx.tmp"),
            format!("{stem}.tid"),
            format!("{stem}.tdict"),
            format!("{stem}.tgi"),
            format!("{stem}.cz"),
            format!("{stem}~var"),
            format!("{stem}.cluster"),
            format!("{stem}.cluster.tmp"),
            format!("{stem}.cluster.alter-tmp"),
            format!("{stem}.primarykey"),
            format!("{stem}.primarykey.tmp"),
            format!("{stem}.durable"),
            // index/view/matview definition files use the RAW name
            // (never longer than the escaped stem) + suffix + `.tmp`
            format!("{stem}.sql.tmp"),
            format!("{stem}.meta.tmp"),
        ];
        for name in &derived {
            assert!(
                name.len() <= NAME_MAX_LEN,
                "derived name exceeds NAME_MAX ({} > {NAME_MAX_LEN}): {}",
                name.len(),
                &name[..name.len().min(80)]
            );
        }
        // The widest documented shape (quarantined ~var blob) uses
        // the full overhead budget exactly.
        let widest = format!(
            "{stem}~var.quarantine-{pid}-{stamp}",
            pid = u32::MAX,
            stamp = u64::MAX
        );
        assert_eq!(widest.len(), NAME_MAX_LEN);
        assert_eq!(MAX_DERIVED_NAME_OVERHEAD, 47);
        // View names bypass `validate_name` but `store_view` refuses
        // raw names whose `.sql.tmp` staging file would exceed
        // NAME_MAX (#581 round 2), so the widest legal view file is
        // exactly 255 bytes.
        let widest_view = format!("{}.sql.tmp", "v".repeat(NAME_MAX_LEN - ".sql.tmp".len()));
        assert_eq!(widest_view.len(), NAME_MAX_LEN);
    }

    #[test]
    fn schema_text_round_trip() {
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("col"),
            ColumnDef::new("sym", ColumnType::Symbol).expect("col"),
            ColumnDef::new("px", ColumnType::Float).expect("col"),
        ];
        assert_eq!(
            format_schema(&schema),
            "ts:timestamp\nsym:symbol\npx:float\n"
        );
        // Parsing a v1 file assigns positional ids 1..=n, so the
        // parsed schema differs from the unset-id original only there.
        let mut expected = schema.clone();
        normalize_column_ids(&mut expected);
        assert_eq!(
            parse_schema_text(&format_schema(&schema)).expect("parse"),
            expected
        );
        assert!(parse_schema_text("no-colon-here\n").is_err());
        assert!(parse_schema_text("").is_err(), "empty schema file");
        assert!(
            parse_schema_text("a:long\na:float\n").is_err(),
            "duplicate column"
        );
        assert!(validate_schema(&[]).is_err());
    }

    fn col_with(name: &str, ty: ColumnType, id: u32, default: Option<ColumnDefault>) -> ColumnDef {
        ColumnDef {
            name: name.to_string(),
            ty,
            id,
            default,
            typmod: NUMERIC_UNCONSTRAINED,
        }
    }

    #[test]
    fn schema_v2_all_default_kinds_round_trip() {
        let schema = vec![
            col_with("b", ColumnType::Bool, 10, Some(ColumnDefault::Bool(true))),
            col_with("n", ColumnType::Long, 11, Some(ColumnDefault::Long(-42))),
            col_with("x", ColumnType::Float, 12, Some(ColumnDefault::Float(1.5))),
            col_with(
                "inf",
                ColumnType::Float,
                13,
                Some(ColumnDefault::Float(f64::INFINITY)),
            ),
            col_with(
                "sym",
                ColumnType::Symbol,
                14,
                Some(ColumnDefault::Symbol("AAPL".to_string())),
            ),
            col_with(
                "ts",
                ColumnType::Timestamp,
                15,
                Some(ColumnDefault::Timestamp(1_700_000_000_000_000_000)),
            ),
            col_with("plain", ColumnType::Long, 16, None),
        ];
        let text = format_schema_with_header(&schema, 6289731393552879725, 3);
        assert!(
            text.starts_with(&format!(
                "{}\n#table 6289731393552879725\n#version 3\n",
                disk_format_marker_line()
            )),
            "{text:?}"
        );
        assert!(text.contains("b:bool#10:default=b1\n"), "{text:?}");
        assert!(text.contains("n:long#11:default=l-42\n"), "{text:?}");
        assert!(text.contains("x:float#12:default=f1.5\n"), "{text:?}");
        assert!(text.contains("inf:float#13:default=finf\n"), "{text:?}");
        assert!(text.contains("sym:symbol#14:default=sAAPL\n"), "{text:?}");
        assert!(
            text.contains("ts:timestamp#15:default=t1700000000000000000\n"),
            "{text:?}"
        );
        assert!(text.contains("plain:long#16\n"), "{text:?}");
        let parsed = parse_schema_file_text(&text).expect("parse v2");
        assert_eq!(parsed.columns, schema);
        assert_eq!(parsed.table_id, Some(6289731393552879725));
        assert_eq!(parsed.version, 3);
        // Bare v2 column lines (no headers) parse the same columns.
        let bare = format_schema(&schema);
        assert_eq!(parse_schema_text(&bare).expect("parse bare v2"), schema);
    }

    #[test]
    fn schema_v2_percent_encoded_symbol_default() {
        // Every byte outside [A-Za-z0-9._-] is %XX-encoded, so the
        // delimiters `:`, `%`, `#`, `=` and spaces survive round-trip.
        let special = "a:b%c#d=e f\\g";
        let schema = vec![col_with(
            "sym",
            ColumnType::Symbol,
            1,
            Some(ColumnDefault::Symbol(special.to_string())),
        )];
        let text = format_schema(&schema);
        assert_eq!(text, "sym:symbol#1:default=sa%3Ab%25c%23d%3De%20f%5Cg\n");
        let parsed = parse_schema_text(&text).expect("parse encoded");
        assert_eq!(parsed, schema);
    }

    #[test]
    fn schema_v1_positional_ids_and_headers() {
        let parsed =
            parse_schema_file_text("ts:timestamp\nsym:symbol\npx:float\n").expect("v1 parse");
        assert_eq!(parsed.version, 1);
        assert_eq!(parsed.table_id, None);
        let ids: Vec<u32> = parsed.columns.iter().map(|c| c.id).collect();
        assert_eq!(ids, [1, 2, 3]);
        assert!(parsed.columns.iter().all(|c| c.default.is_none()));

        let parsed = parse_schema_file_text(
            "#table 42\n#version 7\n# a comment\nts:timestamp#5\npx:float\n",
        )
        .expect("header parse");
        assert_eq!(parsed.table_id, Some(42));
        assert_eq!(parsed.version, 7);
        // Explicit id kept; unset column gets the next unused id.
        assert_eq!(parsed.columns[0].id, 5);
        assert_eq!(parsed.columns[1].id, 6);
    }

    #[test]
    fn schema_v2_duplicate_id_rejected() {
        assert!(
            parse_schema_text("a:long#1\nb:float#1\n").is_err(),
            "duplicate explicit id"
        );
        let schema = vec![
            col_with("a", ColumnType::Long, 2, None),
            col_with("b", ColumnType::Float, 2, None),
        ];
        assert!(validate_schema(&schema).is_err(), "validate duplicate id");
    }

    #[test]
    fn schema_v2_mismatched_default_type_rejected() {
        assert!(
            parse_schema_text("n:long#1:default=sAAPL\n").is_err(),
            "symbol default on long column"
        );
        assert!(parse_schema_text("b:bool#1:default=l3\n").is_err());
        assert!(parse_schema_text("x:float#1:default=b1\n").is_err());
        let schema = vec![col_with(
            "n",
            ColumnType::Long,
            1,
            Some(ColumnDefault::Symbol("AAPL".to_string())),
        )];
        assert!(validate_schema(&schema).is_err());
    }

    #[test]
    fn schema_v2_bad_encodings_rejected() {
        assert!(parse_schema_text("n:long#1:default=lxx\n").is_err());
        assert!(parse_schema_text("s:symbol#1:default=s%zz\n").is_err());
        assert!(parse_schema_text("s:symbol#1:default=s%2\n").is_err());
        assert!(parse_schema_text("s:symbol#1:default=q1\n").is_err());
        assert!(parse_schema_text("n:long#x\n").is_err(), "bad id");
    }
}
