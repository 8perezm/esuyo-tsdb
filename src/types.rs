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

/// One column of a table schema: a name and a type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnDef {
    /// Column name; also the name of its file inside the partition directory.
    pub name: String,
    /// Column type.
    pub ty: ColumnType,
}

impl ColumnDef {
    /// Construct a column definition, validating the name.
    pub fn new(name: impl Into<String>, ty: ColumnType) -> Result<Self> {
        let name = name.into();
        validate_name(&name)?;
        Ok(ColumnDef { name, ty })
    }
}

/// A table schema: an ordered list of columns. Batch vectors must match it exactly.
pub type Schema = Vec<ColumnDef>;

/// Validate a schema: non-empty, valid names, no duplicates.
pub(crate) fn validate_schema(schema: &[ColumnDef]) -> Result<()> {
    if schema.is_empty() {
        return Err(Error::EmptySchema);
    }
    let mut seen = HashSet::with_capacity(schema.len());
    for column in schema {
        validate_name(&column.name)?;
        if !seen.insert(column.name.clone()) {
            return Err(Error::DuplicateColumn(column.name.clone()));
        }
    }
    Ok(())
}

/// Render a schema in `.schema` file format: one `name:type` per line.
pub fn format_schema(schema: &[ColumnDef]) -> String {
    let mut out = String::new();
    for column in schema {
        out.push_str(&column.name);
        out.push(':');
        out.push_str(column.ty.as_str());
        out.push('\n');
    }
    out
}

/// Parse `.schema` file contents (`name:type` per line).
pub fn parse_schema_text(text: &str) -> Result<Vec<ColumnDef>> {
    let mut columns = Vec::new();
    for (index, line) in text.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let (name, ty) = line.split_once(':').ok_or_else(|| {
            Error::InvalidSchemaFile(format!(
                "line {}: expected `name:type`, got {line:?}",
                index + 1
            ))
        })?;
        columns.push(ColumnDef::new(name.trim(), ColumnType::parse(ty.trim())?)?);
    }
    validate_schema(&columns)?;
    Ok(columns)
}

/// Read and parse the `.schema` file at `path`.
pub(crate) fn read_schema_file(path: &Path) -> Result<Vec<ColumnDef>> {
    let text = fs::read_to_string(path)
        .map_err(|e| Error::InvalidSchemaFile(format!("{}: {e}", path.display())))?;
    parse_schema_text(&text).map_err(|e| match e {
        Error::InvalidSchemaFile(message) => {
            Error::InvalidSchemaFile(format!("{}: {message}", path.display()))
        }
        other => other,
    })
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

/// Write `schema` to the `.schema` file at `path` atomically (written
/// to a temp file, fsynced, then renamed over), so a crash mid-write
/// cannot leave a torn/empty schema file behind.
pub(crate) fn write_schema_file(path: &Path, schema: &[ColumnDef]) -> Result<()> {
    let mut tmp_os = path.as_os_str().to_owned();
    tmp_os.push(".tmp");
    let tmp = PathBuf::from(tmp_os);
    {
        let mut f = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        f.write_all(format_schema(schema).as_bytes())?;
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
        assert_eq!(
            parse_schema_text(&format_schema(&schema)).expect("parse"),
            schema
        );
        assert!(parse_schema_text("no-colon-here\n").is_err());
        assert!(parse_schema_text("").is_err(), "empty schema file");
        assert!(
            parse_schema_text("a:long\na:float\n").is_err(),
            "duplicate column"
        );
        assert!(validate_schema(&[]).is_err());
    }
}
