//! Core value types, column types, dates, schemas and ingest batches.
//!
//! Nulls follow q-style sentinels:
//!
//! | Type      | Null sentinel        |
//! |-----------|----------------------|
//! | `Bool`    | *(none — always 0/1)* |
//! | `Long`    | [`LONG_NULL`] (`i64::MIN`, q's `0N`) |
//! | `Float`   | [`FLOAT_NULL`] (`f64::NAN`, q's `0n`) |
//! | `Symbol`  | [`SYMBOL_NULL`] (`u32::MAX` index) |
//! | `Timestamp` | [`TIMESTAMP_NULL`] (`i64::MIN`, nanoseconds since the Unix epoch) |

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

/// The five column types stored by the engine. Every type is fixed-width, so a
/// column is a flat little-endian file with no header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ColumnType {
    /// One byte, 0 or 1. No null value.
    Bool,
    /// 8-byte signed integer.
    Long,
    /// 8-byte IEEE-754 double.
    Float,
    /// 4-byte index into the shared symbol dictionary ([`crate::SymbolDictionary`]).
    Symbol,
    /// 8-byte signed integer, nanoseconds since the Unix epoch.
    Timestamp,
}

impl ColumnType {
    /// On-disk width of one value, in bytes.
    pub fn width(self) -> usize {
        match self {
            ColumnType::Bool => 1,
            ColumnType::Long | ColumnType::Float | ColumnType::Timestamp => 8,
            ColumnType::Symbol => 4,
        }
    }

    /// Canonical lowercase name used in `.schema` files.
    pub fn as_str(self) -> &'static str {
        match self {
            ColumnType::Bool => "bool",
            ColumnType::Long => "long",
            ColumnType::Float => "float",
            ColumnType::Symbol => "symbol",
            ColumnType::Timestamp => "timestamp",
        }
    }

    /// Parse a canonical type name as written in a `.schema` file.
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim() {
            "bool" => Ok(ColumnType::Bool),
            "long" => Ok(ColumnType::Long),
            "float" => Ok(ColumnType::Float),
            "symbol" => Ok(ColumnType::Symbol),
            "timestamp" => Ok(ColumnType::Timestamp),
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
    /// Long default.
    Long(i64),
    /// Float default.
    Float(f64),
    /// Symbol default (the symbol string, not a dictionary index).
    Symbol(String),
    /// Timestamp default (nanoseconds since the Unix epoch).
    Timestamp(i64),
}

impl ColumnDefault {
    /// The column type this default belongs to.
    pub fn ty(&self) -> ColumnType {
        match self {
            ColumnDefault::Bool(_) => ColumnType::Bool,
            ColumnDefault::Long(_) => ColumnType::Long,
            ColumnDefault::Float(_) => ColumnType::Float,
            ColumnDefault::Symbol(_) => ColumnType::Symbol,
            ColumnDefault::Timestamp(_) => ColumnType::Timestamp,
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
        })
    }

    /// Construct a column definition with a stable id and no default,
    /// validating the name.
    pub fn with_id(name: impl Into<String>, ty: ColumnType, id: u32) -> Result<Self> {
        let mut def = ColumnDef::new(name, ty)?;
        def.id = id;
        Ok(def)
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
        if let Some(default) = &column.default {
            if default.ty() != column.ty {
                return Err(Error::InvalidSchemaFile(format!(
                    "default for column {:?} has type {}, expected {}",
                    column.name,
                    default.ty().as_str(),
                    column.ty.as_str()
                )));
            }
            if let ColumnDefault::Symbol(s) = default {
                if s.contains('\n') || s.contains('\r') {
                    return Err(Error::InvalidSchemaFile(format!(
                        "symbol default for column {:?} contains a newline",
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
/// `b0|b1 | l<i64> | f<f64 decimal> | t<ns i64> | s<percent-encoded>`.
fn encode_default(default: &ColumnDefault) -> String {
    match default {
        ColumnDefault::Bool(b) => (if *b { "b1" } else { "b0" }).to_string(),
        ColumnDefault::Long(n) => format!("l{n}"),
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
    }
}

fn decode_default(enc: &str) -> Result<ColumnDefault> {
    let bad = || Error::InvalidSchemaFile(format!("bad default encoding {enc:?}"));
    let (tag, rest) = enc.split_at(1.min(enc.len()));
    // split_at above with len 0 is fine ("" -> tag ""), handled here.
    match (tag, rest) {
        ("b", "0") => Ok(ColumnDefault::Bool(false)),
        ("b", "1") => Ok(ColumnDefault::Bool(true)),
        ("l", digits) => digits
            .parse::<i64>()
            .map(ColumnDefault::Long)
            .map_err(|_| bad()),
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
        _ => Err(bad()),
    }
}

/// Render one column in v1 (`name:type`) or v2
/// (`name:type#<id>[:default=<enc>]`) form.
fn format_column(column: &ColumnDef, v2: bool) -> String {
    let mut out = String::new();
    out.push_str(&column.name);
    out.push(':');
    out.push_str(column.ty.as_str());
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
    let v2 = schema.iter().any(|c| c.id != 0 || c.default.is_some());
    let mut out = String::new();
    for column in schema {
        out.push_str(&format_column(column, v2));
    }
    out
}

/// Render a schema with `#table`/`#version` header lines followed by
/// v2 column lines (design §4.1). `table_id == 0` omits the `#table`
/// line (unset identity); the `#version` line is always written.
pub fn format_schema_with_header(schema: &[ColumnDef], table_id: u64, version: u64) -> String {
    let mut out = String::new();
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
        let ty = ColumnType::parse(ty_text.trim())?;
        let mut def = ColumnDef::new(name.trim(), ty)?;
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
    /// Bool values, each 0 or 1.
    Bool(Vec<u8>),
    /// Long values; [`LONG_NULL`] is null.
    Long(Vec<i64>),
    /// Float values; NaN is null.
    Float(Vec<f64>),
    /// Raw symbol dictionary indexes; [`SYMBOL_NULL`] is null.
    Symbol(Vec<u32>),
    /// Symbol strings to intern on append; `None` is null.
    SymbolStr(Vec<Option<String>>),
    /// Timestamp values (ns since epoch); [`TIMESTAMP_NULL`] is null.
    Timestamp(Vec<i64>),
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
            ColumnData::Long(_) => ColumnType::Long,
            ColumnData::Float(_) => ColumnType::Float,
            ColumnData::Symbol(_) | ColumnData::SymbolStr(_) => ColumnType::Symbol,
            ColumnData::Timestamp(_) => ColumnType::Timestamp,
        }
    }

    /// Number of values in the vector.
    pub fn len(&self) -> usize {
        match self {
            ColumnData::Bool(v) => v.len(),
            ColumnData::Long(v) => v.len(),
            ColumnData::Float(v) => v.len(),
            ColumnData::Symbol(v) => v.len(),
            ColumnData::SymbolStr(v) => v.len(),
            ColumnData::Timestamp(v) => v.len(),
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
    /// Long values.
    Long(&'a [i64]),
    /// Float values.
    Float(&'a [f64]),
    /// Symbol dictionary indexes.
    Symbol(&'a [u32]),
    /// Timestamp values (ns since epoch).
    Timestamp(&'a [i64]),
}

impl<'a> ColumnSlice<'a> {
    /// The column type.
    pub fn column_type(&self) -> ColumnType {
        match self {
            ColumnSlice::Bool(_) => ColumnType::Bool,
            ColumnSlice::Long(_) => ColumnType::Long,
            ColumnSlice::Float(_) => ColumnType::Float,
            ColumnSlice::Symbol(_) => ColumnType::Symbol,
            ColumnSlice::Timestamp(_) => ColumnType::Timestamp,
        }
    }

    /// Number of rows.
    pub fn len(&self) -> usize {
        match self {
            ColumnSlice::Bool(v) => v.len(),
            ColumnSlice::Long(v) => v.len(),
            ColumnSlice::Float(v) => v.len(),
            ColumnSlice::Symbol(v) => v.len(),
            ColumnSlice::Timestamp(v) => v.len(),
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
            ("long", ColumnType::Long, 8),
            ("float", ColumnType::Float, 8),
            ("symbol", ColumnType::Symbol, 4),
            ("timestamp", ColumnType::Timestamp, 8),
        ] {
            assert_eq!(ColumnType::parse(text).expect("known type"), ty);
            assert_eq!(ty.as_str(), text);
            assert_eq!(ty.width(), width);
            assert_eq!(ty.to_string(), text);
        }
        assert!(ColumnType::parse("varchar").is_err());
        assert_eq!(LONG_NULL, i64::MIN);
        assert_eq!(TIMESTAMP_NULL, i64::MIN);
        assert!(FLOAT_NULL.is_nan());
        assert_eq!(SYMBOL_NULL, u32::MAX);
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
            text.starts_with("#table 6289731393552879725\n#version 3\n"),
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
