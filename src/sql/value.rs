//! Result types for the SQL engine: [`Value`], [`ResultSet`],
//! [`QueryResult`] and [`ExecStats`], plus the shared [`SqlType`] and the
//! UTC timestamp helpers (parse/format/truncate/extract) used by the
//! planner, expression evaluator and executor.
//!
//! Timestamps are nanoseconds since the Unix epoch (UTC), exactly as stored
//! by Phase 1. Text rendering follows PostgreSQL conventions: booleans as
//! `t`/`f`, timestamps as `YYYY-MM-DD HH:MM:SS.ffffff`, and SQL NULL as
//! `None` from [`ResultSet::to_text_rows`].

use std::sync::Arc;

use crate::decimal::Decimal;
use crate::error::{Error, Result};
use crate::sql::cancel::{check_token, CancelToken};
use crate::sql::catalog::SymSnapshot;
use crate::symbol::SharedSymbols;
use crate::types::{checked_int, checked_short, ColumnDef, ColumnType, Date};
use crate::uuid::Uuid;

/// Logical SQL types known to the planner. `Symbol` is the dictionary-encoded
/// storage type (`VARCHAR`/`TEXT`/`SYMBOL` columns); `Text` is a plain
/// (momentary) text value such as a string literal or function result.
/// Both surface as [`Value::Text`] in result sets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SqlType {
    /// `BOOLEAN`
    Bool,
    /// `SMALLINT`/`INT2` (stored as `i16`; `i16::MIN` is NULL)
    Short,
    /// `INTEGER`/`INT`/`INT4` (stored as `i32`; `i32::MIN` is NULL)
    Int,
    /// `LONG`/`BIGINT`/`INT`/`INTEGER` (stored as `i64`)
    Long,
    /// `REAL`/`FLOAT4` (stored as `f32`; NaN is NULL)
    Real,
    /// `DOUBLE`/`FLOAT`/`REAL` (stored as `f64`; NaN is NULL)
    Float,
    /// Dictionary-encoded symbol (u32 index); NULL is `u32::MAX`
    Symbol,
    /// Plain text (also used for `CAST(x AS VARCHAR)` results)
    Text,
    /// `TIMESTAMP` (ns since epoch); NULL is `i64::MIN`
    Timestamp,
    /// `DATE` (UTC midnight ns since epoch, stored in a TIMESTAMP column).
    /// A distinct SQL type so date arithmetic and Describe differ from
    /// timestamp; the underlying bytes are unchanged.
    Date,
    /// `TIME` (ns since midnight, stored in a TIMESTAMP column with
    /// the `TIME_TYPMOD` marker, like `DATE`).
    Time,
    /// `TIMESTAMPTZ` (UTC epoch ns, stored in a TIMESTAMP column
    /// with the `TIMESTAMPTZ_TYPMOD` marker; displayed in the
    /// session zone).
    TimestampTz,
    /// `INTERVAL` (expression-only; no storage columns).
    Interval,
    /// `NUMERIC(p,s)` exact decimal; carries the PostgreSQL typmod
    /// (`-1` = unconstrained, see `crate::types::encode_numeric_typmod`).
    Numeric(i32),
    /// `UUID` / `GUID` (16 bytes; the all-zero GUID is NULL).
    Uuid,
    /// PostgreSQL `json` (OID 114). Carried as text in the engine; the
    /// declared type carries the wire OID so drivers decode it as JSON.
    Json,
    /// PostgreSQL `jsonb` (OID 3802), canonical text representation.
    Jsonb,
    /// A PostgreSQL array (OID stored in the variant, e.g. 1009 for
    /// `text[]`, 1016 for `bigint[]`). Carried as PostgreSQL array-literal
    /// text; the OID tells drivers which element loader to use.
    Array(u32),
    /// A declared string/JSON/array column carried in Symbol storage,
    /// preserving its PostgreSQL type OID and typmod for metadata and
    /// the wire protocol. Values behave like text.
    TypedText(u32, i32),
    /// The type of the `NULL` literal (unknown until unified with a context)
    Null,
}

impl SqlType {
    /// Map a storage column type to its SQL type.
    pub fn from_column_type(ty: ColumnType) -> Self {
        match ty {
            ColumnType::Bool => SqlType::Bool,
            ColumnType::Short => SqlType::Short,
            ColumnType::Int => SqlType::Int,
            ColumnType::Long => SqlType::Long,
            // Typmod unknown here; use SqlType::from_column_def where
            // the column (and therefore its typmod) is available.
            ColumnType::Numeric => SqlType::Numeric(crate::types::NUMERIC_UNCONSTRAINED),
            ColumnType::Real => SqlType::Real,
            ColumnType::Float => SqlType::Float,
            ColumnType::Symbol => SqlType::Symbol,
            ColumnType::Timestamp => SqlType::Timestamp,
            ColumnType::Uuid => SqlType::Uuid,
        }
    }

    /// The PostgreSQL wire OID for this logical type. Result cells are
    /// encoded in text format (JSON is its UTF-8 bytes; arrays are the
    /// PostgreSQL array literal), so the OID is what makes drivers parse
    /// them into native JSON / list values.
    pub fn oid(self) -> u32 {
        match self {
            SqlType::Bool => 16,
            SqlType::Short => 21,
            SqlType::Int => 23,
            SqlType::Long => 20,
            SqlType::Real => 700,
            SqlType::Float => 701,
            SqlType::Symbol | SqlType::Text => 25,
            SqlType::Timestamp => 1114,
            SqlType::Date => 1082,
            SqlType::Time => 1083,
            SqlType::TimestampTz => 1184,
            SqlType::Interval => 1186,
            SqlType::Numeric(_) => 1700,
            SqlType::Uuid => 2950,
            SqlType::Json => 114,
            SqlType::Jsonb => 3802,
            SqlType::Array(oid) => oid,
            SqlType::TypedText(oid, _) => oid,
            SqlType::Null => 705,
        }
    }

    /// Element type for a PostgreSQL array type OID (`1185` ->
    /// `TIMESTAMPTZ`, `1182` -> `DATE`,...). `None` for OIDs that are
    /// not array types this engine models.
    pub fn from_array_oid(oid: u32) -> Option<Self> {
        Some(match oid {
            1000 => SqlType::Bool,
            1005 => SqlType::Short,
            1007 => SqlType::Int,
            1009 | 1015 => SqlType::Text,
            // 1020 is this engine's legacy int8[] alias (decode_binary
            // accepts it too); canonical bigint[] is 1016.
            1016 | 1020 => SqlType::Long,
            1021 => SqlType::Real,
            1022 => SqlType::Float,
            1115 => SqlType::Timestamp,
            1182 => SqlType::Date,
            1183 => SqlType::Time,
            1185 => SqlType::TimestampTz,
            1187 => SqlType::Interval,
            1231 => SqlType::Numeric(crate::types::NUMERIC_UNCONSTRAINED),
            2951 => SqlType::Uuid,
            3807 => SqlType::Jsonb,
            _ => return None,
        })
    }

    /// Map a full column definition to its SQL type, preserving the
    /// numeric typmod.
    pub fn from_column_def(col: &ColumnDef) -> Self {
        if col.is_date() {
            return SqlType::Date;
        }
        if col.is_time() {
            return SqlType::Time;
        }
        if col.is_timestamptz() {
            return SqlType::TimestampTz;
        }
        match col.ty {
            ColumnType::Numeric => SqlType::Numeric(col.typmod),
            ColumnType::Symbol => {
                if col.declared_symbol_type() == crate::types::DeclaredSymbolType::Legacy {
                    SqlType::Symbol
                } else {
                    let (oid, tm) = col.pg_type_typmod();
                    SqlType::TypedText(oid, tm)
                }
            }
            other => Self::from_column_type(other),
        }
    }

    /// PostgreSQL typmod for declared types (R1); `None` when unknown
    /// or unconstrained-by-nothing.
    pub fn pg_typmod(self) -> Option<i32> {
        match self {
            SqlType::TypedText(_, tm) => Some(tm),
            _ => None,
        }
    }

    /// Whether this type is a string/JSON/array column backed by Symbol
    /// storage (or plain text/Symbol).
    pub fn is_text_like(self) -> bool {
        matches!(
            self,
            SqlType::Symbol | SqlType::Text | SqlType::TypedText(_, _)
        )
    }

    /// PostgreSQL typmod of a numeric SQL type (`-1` unconstrained);
    /// `None` for non-numeric types.
    pub fn typmod(self) -> Option<i32> {
        match self {
            SqlType::Numeric(tm) => Some(tm),
            // DATE is physically a TIMESTAMP; carry the schema marker so
            // CREATE TABLE can persist its distinct SQL type.
            SqlType::Date => Some(crate::types::DATE_TYPMOD),
            SqlType::Time => Some(crate::types::TIME_TYPMOD),
            SqlType::TimestampTz => Some(crate::types::TIMESTAMPTZ_TYPMOD),
            _ => None,
        }
    }

    /// Precision of a constrained numeric type; `None` otherwise.
    pub fn precision(self) -> Option<u16> {
        match self {
            SqlType::Numeric(tm) => crate::types::numeric_precision(tm),
            _ => None,
        }
    }

    /// Scale of a numeric type (`0` when unconstrained/non-numeric).
    pub fn scale(self) -> i16 {
        match self {
            SqlType::Numeric(tm) => crate::types::numeric_scale(tm),
            _ => 0,
        }
    }

    /// The storage type backing this SQL type (`Text` is stored as `Symbol`).
    pub fn to_column_type(self) -> Option<ColumnType> {
        match self {
            SqlType::Bool => Some(ColumnType::Bool),
            SqlType::Short => Some(ColumnType::Short),
            SqlType::Int => Some(ColumnType::Int),
            SqlType::Long => Some(ColumnType::Long),
            SqlType::Real => Some(ColumnType::Real),
            SqlType::Float => Some(ColumnType::Float),
            SqlType::Symbol | SqlType::Text | SqlType::TypedText(_, _) => Some(ColumnType::Symbol),
            SqlType::Timestamp | SqlType::Date | SqlType::Time | SqlType::TimestampTz => {
                Some(ColumnType::Timestamp)
            }
            // INTERVAL columns are not supported (expression-only type).
            SqlType::Interval => None,
            SqlType::Numeric(_) => Some(ColumnType::Numeric),
            SqlType::Uuid => Some(ColumnType::Uuid),
            // JSON / array results are text-format values, never stored in
            // typed columns; if one is inserted into a table it lands in a
            // SYMBOL/TEXT column verbatim.
            SqlType::Json | SqlType::Jsonb | SqlType::Array(_) => Some(ColumnType::Symbol),
            SqlType::Null => None,
        }
    }

    /// Canonical name used in diagnostics.
    pub fn as_str(self) -> &'static str {
        match self {
            SqlType::Bool => "boolean",
            SqlType::Short => "smallint",
            SqlType::Int => "integer",
            SqlType::Long => "long",
            SqlType::Real => "real",
            SqlType::Float => "double",
            SqlType::Symbol => "symbol",
            SqlType::Text => "text",
            SqlType::Timestamp => "timestamp",
            SqlType::Date => "date",
            SqlType::Time => "time",
            SqlType::TimestampTz => "timestamptz",
            SqlType::Interval => "interval",
            SqlType::Numeric(_) => "numeric",
            SqlType::Uuid => "uuid",
            SqlType::Json => "json",
            SqlType::Jsonb => "jsonb",
            SqlType::Array(_) => "array",
            SqlType::TypedText(_, _) => "text",
            SqlType::Null => "null",
        }
    }

    /// The PostgreSQL type name `pg_typeof` reports for this SQL
    /// type (e.g. `TIME` → `time without time zone`, `DATE` →
    /// `date`). `Symbol` columns surface as `text`, matching their
    /// result-set representation.
    pub fn pg_typeof_name(self) -> &'static str {
        match self {
            SqlType::Bool => "boolean",
            SqlType::Short => "smallint",
            SqlType::Int => "integer",
            SqlType::Long => "bigint",
            SqlType::Real => "real",
            SqlType::Float => "double precision",
            SqlType::Symbol | SqlType::Text => "text",
            SqlType::Timestamp => "timestamp without time zone",
            SqlType::Date => "date",
            SqlType::Time => "time without time zone",
            SqlType::TimestampTz => "timestamp with time zone",
            SqlType::Interval => "interval",
            SqlType::Numeric(_) => "numeric",
            SqlType::Uuid => "uuid",
            SqlType::Json => "json",
            SqlType::Jsonb => "jsonb",
            SqlType::Array(_) => "ARRAY",
            SqlType::TypedText(oid, _) => match oid {
                25 => "text",
                1043 => "character varying",
                1042 => "character",
                19 => "name",
                114 => "json",
                3802 => "jsonb",
                22 => "int2vector",
                30 => "oidvector",
                _ => "ARRAY",
            },
            SqlType::Null => "unknown",
        }
    }

    /// Whether this is one of the numeric types.
    pub fn is_numeric(self) -> bool {
        matches!(
            self,
            SqlType::Short
                | SqlType::Int
                | SqlType::Long
                | SqlType::Real
                | SqlType::Float
                | SqlType::Numeric(_)
        )
    }

    /// Whether this is one of the integer types.
    pub fn is_integer(self) -> bool {
        matches!(self, SqlType::Short | SqlType::Int | SqlType::Long)
    }
}

impl std::fmt::Display for SqlType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A single SQL value in a result set.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// SQL NULL (any type).
    Null,
    /// Boolean value.
    Bool(bool),
    /// 64-bit integer.
    Long(i64),
    /// 64-bit float. Computed results may carry a genuine NaN (as in
    /// PostgreSQL); only storage slices use NaN as their NULL sentinel,
    /// and those surface as [`Value::Null`] when read.
    Float(f64),
    /// Text (symbol columns surface here as their dictionary string).
    Text(String),
    /// Timestamp, nanoseconds since the Unix epoch (UTC).
    Timestamp(i64),
    /// Date, stored as UTC-midnight nanoseconds since the epoch. The
    /// bytes are exactly those a `TIMESTAMP` at midnight would carry;
    /// the separate variant keeps SQL `date` semantics (day arithmetic,
    /// `YYYY-MM-DD` text, OID 1082) distinct from `timestamp`.
    Date(i64),
    /// Time of day, nanoseconds since midnight (0..86_400e9). Like
    /// `DATE`, it travels type-erased as a small `ScalarRef::Timestamp`
    /// through the vector evaluator and is re-tagged by planned type.
    Time(i64),
    /// Timestamp with time zone, nanoseconds since the Unix epoch
    /// (UTC instant — identical bytes to `Timestamp`; displayed in
    /// the session zone).
    TimestampTz(i64),
    /// Interval: (months, days, time nanoseconds), PostgreSQL's
    /// three-field representation. Expression-only.
    Interval(crate::sql::tz::PgInterval),
    /// Exact decimal value (specials are genuine values here:
    /// `NaN`/`±Infinity` are not NULL for numeric).
    Numeric(Decimal),
    /// UUID/GUID (16 bytes; the all-zero GUID is NULL).
    Uuid(Uuid),
}

impl Value {
    /// Whether this value is SQL NULL.
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    /// Render Postgres-style: `t`/`f` for bools, `YYYY-MM-DD HH:MM:SS.ffffff`
    /// for timestamps, a plain decimal for numbers, the string itself for
    /// text, and `None` for NULL. A computed float NaN renders as `NaN`.
    pub fn to_text(&self) -> Option<String> {
        self.to_text_with_precision(6)
    }

    /// Same as [`Self::to_text`], but renders timestamps with `digits`
    /// fractional digits (6 = PostgreSQL default, 9 = lossless tick data).
    pub fn to_text_with_precision(&self, digits: usize) -> Option<String> {
        match self {
            Value::Null => None,
            Value::Bool(b) => Some(if *b { "t".to_string() } else { "f".to_string() }),
            Value::Long(v) => Some(v.to_string()),
            Value::Float(v) => Some(format_float(*v)),
            Value::Text(s) => Some(s.clone()),
            Value::Timestamp(ns) => Some(format_timestamp_ns_precision(*ns, digits)),
            Value::TimestampTz(ns) => Some(format_timestamptz_ns_precision(
                *ns,
                crate::sql::tz::current_zone(),
                digits,
            )),
            Value::Time(ns) => Some(format_time_ns_precision(*ns, digits)),
            Value::Interval(iv) => Some(crate::sql::tz::format_interval_pg(*iv)),
            Value::Date(ns) => Some(format_date_ns(*ns)),
            Value::Numeric(d) => Some(d.to_display_string()),
            Value::Uuid(u) => {
                if u.is_null() {
                    None
                } else {
                    Some(u.to_string())
                }
            }
        }
    }
}

/// Format an `f64` the Postgres way (Rust's `Display` already matches for
/// ordinary values, e.g. `10.0` prints as `10`; infinities use PG spelling).
pub(crate) fn format_float(v: f64) -> String {
    let mut out = String::with_capacity(24);
    let _ = write_float(v, &mut out);
    out
}

/// Same bytes as [`format_float`], written straight into any `fmt::Write`.
/// The columnar COPY encoder uses this to format into a shared byte buffer
/// instead of allocating a `String` per float cell.
///
/// PostgreSQL's `float8out` picks scientific notation when the decimal
/// exponent is < -4 or >= 15 (`DBL_DIG`), using the shortest round-trip
/// digits and an `e±XX` exponent with at least two digits (verified on
/// the PG 18.7 oracle: `1e14` -> `100000000000000`, `1e15` -> `1e+15`,
/// `1e-5` -> `1e-05`, `5e-324` -> `5e-324`).
pub(crate) fn write_float<W: std::fmt::Write + ?Sized>(v: f64, w: &mut W) -> std::fmt::Result {
    if v.is_infinite() {
        if v > 0.0 {
            w.write_str("Infinity")
        } else {
            w.write_str("-Infinity")
        }
    } else if v.is_nan() {
        w.write_str("NaN")
    } else if v == 0.0 {
        // PostgreSQL renders negative zero as `-0`
        // (`'-0'::float8::text` -> '-0', verified on the PG 18.7 oracle).
        w.write_str(if v.is_sign_negative() { "-0" } else { "0" })
    } else {
        write_shortest_decimal(w, &format!("{v:e}"), 15)
    }
}

/// Render Rust's shortest scientific form (`[-]d[.ddd]e<exp>`) the way
/// PostgreSQL does: fixed notation unless `exp < -4 || exp >= sci_limit`,
/// scientific exponents signed with at least two digits.
fn write_shortest_decimal<W: std::fmt::Write + ?Sized>(
    w: &mut W,
    sci: &str,
    sci_limit: i32,
) -> std::fmt::Result {
    let (mantissa, exp_str) = sci.split_once('e').expect("LowerExp form");
    let exp: i32 = exp_str.parse().expect("LowerExp exponent");
    let (neg, mantissa) = match mantissa.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, mantissa),
    };
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    if neg {
        w.write_str("-")?;
    }
    if exp < -4 || exp >= sci_limit {
        w.write_str(&digits[..1])?;
        if digits.len() > 1 {
            w.write_str(".")?;
            w.write_str(&digits[1..])?;
        }
        let sign = if exp < 0 { "-" } else { "+" };
        let magnitude = exp.unsigned_abs();
        if magnitude < 10 {
            write!(w, "e{sign}0{magnitude}")
        } else {
            write!(w, "e{sign}{magnitude}")
        }
    } else if exp >= 0 {
        let int_len = (exp as usize) + 1;
        if digits.len() <= int_len {
            w.write_str(&digits)?;
            for _ in digits.len()..int_len {
                w.write_str("0")?;
            }
        } else {
            w.write_str(&digits[..int_len])?;
            w.write_str(".")?;
            w.write_str(&digits[int_len..])?;
        }
        Ok(())
    } else {
        w.write_str("0.")?;
        for _ in 0..(-exp - 1) {
            w.write_str("0")?;
        }
        w.write_str(&digits)
    }
}

/// Format an `f32` the Postgres `real` way: the shortest decimal that
/// round-trips to the same `f32` (Rust's `Display` for `f32` already
/// produces the shortest round-trip form, e.g. `0.1` for the `f32`
/// nearest 0.1 — widening to `f64` first would print
/// `0.10000000149011612` instead).
pub(crate) fn format_real(v: f32) -> String {
    let mut out = String::with_capacity(16);
    let _ = write_real(v, &mut out);
    out
}

/// Same bytes as [`format_real`], written straight into any `fmt::Write`
/// (the columnar COPY encoder's shared byte buffer).
///
/// PostgreSQL's `float4out` uses the `f32` shortest digits with the
/// `FLT_DIG` (6) scientific threshold: `999999` -> `999999`,
/// `1000000` -> `1e+06` (oracle-verified).
pub(crate) fn write_real<W: std::fmt::Write + ?Sized>(v: f32, w: &mut W) -> std::fmt::Result {
    if v.is_infinite() {
        if v > 0.0 {
            w.write_str("Infinity")
        } else {
            w.write_str("-Infinity")
        }
    } else if v.is_nan() {
        w.write_str("NaN")
    } else if v == 0.0 {
        w.write_str(if v.is_sign_negative() { "-0" } else { "0" })
    } else {
        write_shortest_decimal(w, &format!("{v:e}"), 6)
    }
}

/// One typed result column, column-wise with `None` for NULLs.
#[derive(Debug, Clone)]
pub enum ResultColumn {
    /// Boolean column.
    Bool(Vec<Option<bool>>),
    /// Smallint column (`i16` values; `None` is NULL).
    Short(Vec<Option<i16>>),
    /// Integer column (`i32` values; `None` is NULL).
    Int(Vec<Option<i32>>),
    /// Long column.
    Long(Vec<Option<i64>>),
    /// Real column (`f32` values; NaN is stored as `None`).
    Real(Vec<Option<f32>>),
    /// Float column. `None` is NULL; a computed NaN is stored as
    /// `Some(NaN)` (storage-originated NULLs never reach here as NaN).
    Float(Vec<Option<f64>>),
    /// Text column (symbol columns land here when their values are
    /// computed text rather than dictionary references).
    Text(Vec<Option<String>>),
    /// Dictionary-encoded symbol column: one dictionary index per row
    /// (`None` is NULL) plus the shared append-only arena and length
    /// watermark of the query snapshot that produced the ids. Text is
    /// resolved only on demand ([`ResultColumn::text_at`],
    /// [`ResultSet::rows`], [`ResultSet::to_text_rows`], wire/COPY
    /// encoders), so a result with millions of symbol cells performs
    /// no per-row string allocation. Ids at or beyond `len` (interned
    /// after the snapshot) resolve as NULL, exactly as the previous
    /// owned-text representation materialised them.
    Symbol {
        /// Dictionary indexes per row (`None` is NULL).
        ids: Vec<Option<u32>>,
        /// Shared append-only symbol arena.
        symbols: Arc<SharedSymbols>,
        /// Snapshot watermark: only ids `< len` resolve.
        len: usize,
    },
    /// Timestamp column (ns since epoch).
    Timestamp(Vec<Option<i64>>),
    /// Date column (UTC-midnight ns since epoch; rendered as `YYYY-MM-DD`).
    Date(Vec<Option<i64>>),
    /// Time column (ns since midnight; rendered `HH:MM:SS.ffffff`).
    Time(Vec<Option<i64>>),
    /// Timestamptz column (UTC instant ns; rendered in the session zone).
    TimestampTz(Vec<Option<i64>>),
    /// Interval column (expression results; rendered PG-style).
    Interval(Vec<Option<crate::sql::tz::PgInterval>>),
    /// Exact decimal column.
    Numeric(Vec<Option<Decimal>>),
    /// UUID/GUID column (`None` is the all-null sentinel).
    Uuid(Vec<Option<Uuid>>),
}

impl PartialEq for ResultColumn {
    /// Representation-insensitive equality: a [`Symbol`](Self::Symbol)
    /// column equals a [`Text`](Self::Text) column (or another symbol
    /// column over a different snapshot) when every resolved text
    /// matches, so results compare identically regardless of how the
    /// executor chose to carry symbol values.
    fn eq(&self, other: &Self) -> bool {
        use ResultColumn as RC;
        // Numeric-family columns compare by value across widths
        // (a widened Long column equals the same smallint values in a
        // Short column), so intermediate widening never changes
        // observable equality — the wire format still depends on the
        // concrete variant.
        if is_numeric_column(self) && is_numeric_column(other) {
            if matches!(self, RC::Numeric(_)) || matches!(other, RC::Numeric(_)) {
                return decimal_columns_eq(self, other);
            }
            return numeric_columns_eq(self, other);
        }
        match (self, other) {
            (
                RC::Symbol {
                    ids: a,
                    symbols: sa,
                    len: la,
                },
                RC::Symbol {
                    ids: b,
                    symbols: sb,
                    len: lb,
                },
            ) => {
                if Arc::ptr_eq(sa, sb) && la == lb {
                    return a == b;
                }
                a.len() == b.len()
                    && a.iter()
                        .zip(b.iter())
                        .all(|(x, y)| symbol_text_at(sa, *la, *x) == symbol_text_at(sb, *lb, *y))
            }
            (RC::Symbol { ids, symbols, len }, RC::Text(texts)) => {
                symbol_texts_eq(ids, symbols, *len, texts)
            }
            (RC::Text(texts), RC::Symbol { ids, symbols, len }) => {
                symbol_texts_eq(ids, symbols, *len, texts)
            }
            (RC::Bool(a), RC::Bool(b)) => a == b,
            (RC::Long(a), RC::Long(b)) => a == b,
            (RC::Float(a), RC::Float(b)) => a == b,
            (RC::Text(a), RC::Text(b)) => a == b,
            (RC::Timestamp(a), RC::Timestamp(b)) => a == b,
            (RC::Date(a), RC::Date(b)) => a == b,
            (RC::Time(a), RC::Time(b)) => a == b,
            (RC::TimestampTz(a), RC::TimestampTz(b)) => a == b,
            (RC::Interval(a), RC::Interval(b)) => a == b,
            (RC::Uuid(a), RC::Uuid(b)) => a == b,
            _ => false,
        }
    }
}

/// Whether this column is one of the numeric-family result columns.
fn is_numeric_column(col: &ResultColumn) -> bool {
    matches!(
        col,
        ResultColumn::Short(_)
            | ResultColumn::Int(_)
            | ResultColumn::Long(_)
            | ResultColumn::Real(_)
            | ResultColumn::Float(_)
            | ResultColumn::Numeric(_)
    )
}

/// One numeric-family cell as an exact `Decimal` (outer `None` for
/// non-numeric columns; float NaN cells read as NULL, mirroring
/// [`numeric_cell`]).
fn decimal_cell(col: &ResultColumn, i: usize) -> Option<Option<Decimal>> {
    use ResultColumn as RC;
    let cell = match col {
        RC::Short(v) => v
            .get(i)
            .copied()
            .flatten()
            .map(|x| Decimal::from_i64(i64::from(x))),
        RC::Int(v) => v
            .get(i)
            .copied()
            .flatten()
            .map(|x| Decimal::from_i64(i64::from(x))),
        RC::Long(v) => v.get(i).copied().flatten().map(Decimal::from_i64),
        RC::Real(v) => v
            .get(i)
            .copied()
            .flatten()
            .filter(|x| !x.is_nan())
            .map(Decimal::from_f32),
        RC::Float(v) => v
            .get(i)
            .copied()
            .flatten()
            .filter(|x| !x.is_nan())
            .map(Decimal::from_f64),
        RC::Numeric(v) => v.get(i).cloned().flatten(),
        _ => return None,
    };
    Some(cell)
}

fn decimal_columns_eq(a: &ResultColumn, b: &ResultColumn) -> bool {
    a.len() == b.len()
        && (0..a.len()).all(|i| decimal_cell(a, i).flatten() == decimal_cell(b, i).flatten())
}

/// One numeric cell widened for cross-width comparison: integers exact
/// in `i64`, reals/doubles in `f64` (an `f32` widens exactly).
#[derive(Clone, Copy, PartialEq)]
enum NumCell {
    I(i64),
    F(f64),
}

fn numeric_cell(col: &ResultColumn, i: usize) -> Option<Option<NumCell>> {
    use ResultColumn as RC;
    let cell = match col {
        RC::Short(v) => v
            .get(i)
            .copied()
            .flatten()
            .map(|x| NumCell::I(i64::from(x))),
        RC::Int(v) => v
            .get(i)
            .copied()
            .flatten()
            .map(|x| NumCell::I(i64::from(x))),
        RC::Long(v) => v.get(i).copied().flatten().map(NumCell::I),
        RC::Real(v) => v
            .get(i)
            .copied()
            .flatten()
            .filter(|x| !x.is_nan())
            .map(|x| NumCell::F(f64::from(x))),
        RC::Float(v) => v
            .get(i)
            .copied()
            .flatten()
            .filter(|x| !x.is_nan())
            .map(NumCell::F),
        _ => return None,
    };
    Some(cell)
}

fn numeric_cells_eq(a: Option<NumCell>, b: Option<NumCell>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(NumCell::I(x)), Some(NumCell::I(y))) => x == y,
        (Some(NumCell::F(x)), Some(NumCell::F(y))) => x == y,
        (Some(NumCell::I(x)), Some(NumCell::F(y))) | (Some(NumCell::F(y)), Some(NumCell::I(x))) => {
            // Exact for integral floats in i64 range (mirrors
            // `compare_long_float` in expr.rs); else compare in f64.
            if y == y.trunc()
                && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&y)
            {
                x == y as i64
            } else {
                x as f64 == y
            }
        }
        _ => false,
    }
}

fn numeric_columns_eq(a: &ResultColumn, b: &ResultColumn) -> bool {
    a.len() == b.len()
        && (0..a.len())
            .all(|i| numeric_cells_eq(numeric_cell(a, i).flatten(), numeric_cell(b, i).flatten()))
}

/// Resolve one stored symbol cell (`None` = NULL) within a snapshot
/// watermark; `None` also covers ids at/beyond the watermark.
pub(crate) fn symbol_text_at(symbols: &SharedSymbols, len: usize, id: Option<u32>) -> Option<&str> {
    id.and_then(|idx| symbols.get_str_within(idx, len))
}

fn symbol_texts_eq(
    ids: &[Option<u32>],
    symbols: &SharedSymbols,
    len: usize,
    texts: &[Option<String>],
) -> bool {
    ids.len() == texts.len()
        && ids
            .iter()
            .zip(texts.iter())
            .all(|(id, t)| symbol_text_at(symbols, len, *id) == t.as_deref())
}

impl ResultColumn {
    /// An empty column of the kind backing `ty` (`Symbol`/`Text`/`Null`
    /// all use the text backing).
    pub fn empty_for_type(ty: SqlType) -> Self {
        match ty {
            SqlType::Bool => ResultColumn::Bool(Vec::new()),
            SqlType::Short => ResultColumn::Short(Vec::new()),
            SqlType::Int => ResultColumn::Int(Vec::new()),
            SqlType::Long => ResultColumn::Long(Vec::new()),
            SqlType::Real => ResultColumn::Real(Vec::new()),
            SqlType::Float => ResultColumn::Float(Vec::new()),
            SqlType::Numeric(_) => ResultColumn::Numeric(Vec::new()),
            SqlType::Uuid => ResultColumn::Uuid(Vec::new()),
            SqlType::Timestamp => ResultColumn::Timestamp(Vec::new()),
            SqlType::Date => ResultColumn::Date(Vec::new()),
            SqlType::Time => ResultColumn::Time(Vec::new()),
            SqlType::TimestampTz => ResultColumn::TimestampTz(Vec::new()),
            SqlType::Interval => ResultColumn::Interval(Vec::new()),
            SqlType::Symbol
            | SqlType::Text
            | SqlType::TypedText(_, _)
            | SqlType::Null
            | SqlType::Json
            | SqlType::Jsonb
            | SqlType::Array(_) => ResultColumn::Text(Vec::new()),
        }
    }

    /// Build a dictionary-encoded symbol column from raw storage ids
    /// (`SYMBOL_NULL` cells are passed through as `None` by callers
    /// mapping sentinels; ids are stored as given).
    ///
    /// When `dict` carries a virtual-catalog overlay, ids may belong
    /// to the detached overlay arena, which a `Symbol` column (with
    /// its arena and watermark) cannot represent — materialise to
    /// owned text via the merged snapshot instead, so no `Symbol`
    /// column ever carries overlay ids. Dual snapshots
    /// stay encoded over the live arena when no cell carries a
    /// tagged arena id; a tagged cell forces the text path.
    pub fn from_symbol_ids(ids: Vec<Option<u32>>, dict: &SymSnapshot) -> Self {
        if dict.is_dual() {
            // A dual snapshot's result stays
            // dictionary-encoded over the LIVE arena (watermark =
            // `base_len`, so untagged ids render exactly as the dual
            // snapshot renders them) unless some cell actually
            // carries a tagged arena id, which only the overlay can
            // render — those results materialise to text as before.
            // `SYMBOL_NULL` (u32::MAX) carries the tag bit but is
            // the NULL sentinel, not an arena id.
            let any_tagged = ids
                .iter()
                .flatten()
                .any(|&i| i != u32::MAX && i & crate::sql::catalog::ARENA_TAG != 0);
            if !any_tagged {
                return ResultColumn::Symbol {
                    ids,
                    symbols: dict.shared_arena(),
                    len: dict.base_len(),
                };
            }
            return ResultColumn::Text(ids.iter().map(|id| id.and_then(|i| dict.get(i))).collect());
        }
        if dict.has_overlay() {
            return ResultColumn::Text(ids.iter().map(|id| id.and_then(|i| dict.get(i))).collect());
        }
        ResultColumn::Symbol {
            ids,
            symbols: dict.shared_arena(),
            len: dict.len(),
        }
    }

    /// Borrowed text of cell `i` for text/symbol columns: outer
    /// `None` when this is not a text-like column, inner `None` for a
    /// NULL (or out-of-snapshot) cell. Never allocates.
    pub(crate) fn as_text_at(&self, i: usize) -> Option<Option<&str>> {
        match self {
            ResultColumn::Text(v) => Some(v.get(i).and_then(|o| o.as_deref())),
            ResultColumn::Symbol { ids, symbols, len } => {
                Some(symbol_text_at(symbols, *len, ids.get(i).copied().flatten()))
            }
            _ => None,
        }
    }

    /// Borrowed text of cell `i`, or `None` for NULL cells and
    /// non-text columns. Never allocates.
    pub fn text_at(&self, i: usize) -> Option<&str> {
        self.as_text_at(i).flatten()
    }

    /// Number of values in the column.
    pub fn len(&self) -> usize {
        match self {
            ResultColumn::Bool(v) => v.len(),
            ResultColumn::Short(v) => v.len(),
            ResultColumn::Int(v) => v.len(),
            ResultColumn::Long(v) => v.len(),
            ResultColumn::Real(v) => v.len(),
            ResultColumn::Float(v) => v.len(),
            ResultColumn::Text(v) => v.len(),
            ResultColumn::Symbol { ids, .. } => ids.len(),
            ResultColumn::Timestamp(v) => v.len(),
            ResultColumn::Date(v) => v.len(),
            ResultColumn::Time(v) => v.len(),
            ResultColumn::TimestampTz(v) => v.len(),
            ResultColumn::Interval(v) => v.len(),
            ResultColumn::Numeric(v) => v.len(),
            ResultColumn::Uuid(v) => v.len(),
        }
    }

    /// Whether the column has no values.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Reserve capacity for `additional` more values (avoids repeated
    /// realloc-copy growth when building from known-size rows).
    pub fn reserve(&mut self, additional: usize) {
        match self {
            ResultColumn::Bool(v) => v.reserve(additional),
            ResultColumn::Short(v) => v.reserve(additional),
            ResultColumn::Int(v) => v.reserve(additional),
            ResultColumn::Long(v) => v.reserve(additional),
            ResultColumn::Real(v) => v.reserve(additional),
            ResultColumn::Float(v) => v.reserve(additional),
            ResultColumn::Text(v) => v.reserve(additional),
            ResultColumn::Symbol { ids, .. } => ids.reserve(additional),
            ResultColumn::Timestamp(v) => v.reserve(additional),
            ResultColumn::Date(v) => v.reserve(additional),
            ResultColumn::Time(v) => v.reserve(additional),
            ResultColumn::TimestampTz(v) => v.reserve(additional),
            ResultColumn::Interval(v) => v.reserve(additional),
            ResultColumn::Numeric(v) => v.reserve(additional),
            ResultColumn::Uuid(v) => v.reserve(additional),
        }
    }

    /// Append one value, converting between compatible numeric types and
    /// mapping float NaN / timestamp `i64::MIN` sentinels to NULLs.
    pub fn append_value(&mut self, value: Value) -> Result<()> {
        column_append(self, value)
    }
}

/// A query result set: column names plus column-wise typed data.
#[derive(Debug, Clone, PartialEq)]
pub struct ResultSet {
    /// Output column names, in order.
    pub column_names: Vec<String>,
    /// Column-wise data, aligned with `column_names`.
    pub columns: Vec<ResultColumn>,
    /// Declared output types (aligned with `column_names` when
    /// non-empty; carries numeric typmods to the wire layer).
    pub column_types: Vec<SqlType>,
    /// Per-column PostgreSQL wire OID overrides from catalog view
    /// definitions (`None` = derive the OID from the result column's
    /// logical/storage type as before). This carries catalog OIDs such as
    /// oid=26, name=19, int2vector=22 through to RowDescription.
    pub column_oids: Vec<Option<u32>>,
}

impl ResultSet {
    /// Build a result set from row-wise values (used after sorting,
    /// distinct/group finalization, and by tests).
    pub fn from_rows(
        column_names: Vec<String>,
        types: &[SqlType],
        rows: Vec<Vec<Value>>,
    ) -> Result<Self> {
        let mut columns: Vec<ResultColumn> = types
            .iter()
            .map(|ty| ResultColumn::empty_for_type(*ty))
            .collect();
        for column in &mut columns {
            column.reserve(rows.len());
        }
        for row in &rows {
            if row.len() != columns.len() {
                return Err(Error::TypeError(format!(
                    "result row has {} values but {} columns were declared",
                    row.len(),
                    columns.len()
                )));
            }
            for (column, value) in columns.iter_mut().zip(row.iter()) {
                column_append(column, value.clone())?;
            }
        }
        Ok(ResultSet {
            column_names,
            columns,
            column_types: types.to_vec(),
            column_oids: Vec::new(),
        })
    }

    /// [`ResultSet::from_rows`] consuming the rows: values move into
    /// the columns instead of cloning (text values would otherwise be
    /// allocated twice — once building the row, once here). Phase 7c
    /// Q11: on 100k-row results the extra clone pass was measurable.
    pub(crate) fn from_owned_rows(
        column_names: Vec<String>,
        types: &[SqlType],
        rows: Vec<Vec<Value>>,
    ) -> Result<Self> {
        let mut columns: Vec<ResultColumn> = types
            .iter()
            .map(|ty| ResultColumn::empty_for_type(*ty))
            .collect();
        for column in &mut columns {
            column.reserve(rows.len());
        }
        for row in rows {
            if row.len() != columns.len() {
                return Err(Error::TypeError(format!(
                    "result row has {} values but {} columns were declared",
                    row.len(),
                    columns.len()
                )));
            }
            for (column, value) in columns.iter_mut().zip(row) {
                column_append(column, value)?;
            }
        }
        Ok(ResultSet {
            column_names,
            columns,
            column_types: types.to_vec(),
            column_oids: Vec::new(),
        })
    }

    /// An empty result set with the given shape.
    pub fn empty(column_names: Vec<String>, types: &[SqlType]) -> Self {
        ResultSet {
            columns: types
                .iter()
                .map(|ty| ResultColumn::empty_for_type(*ty))
                .collect(),
            column_names,
            column_types: types.to_vec(),
            column_oids: Vec::new(),
        }
    }

    /// Number of rows.
    pub fn row_count(&self) -> usize {
        self.columns.first().map_or(0, ResultColumn::len)
    }

    /// Number of columns.
    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    /// Column names.
    pub fn column_names(&self) -> &[String] {
        &self.column_names
    }

    /// Column-wise data.
    pub fn column_data(&self) -> &[ResultColumn] {
        &self.columns
    }

    /// Materialize the result row-wise as [`Value`]s.
    pub fn rows(&self) -> Vec<Vec<Value>> {
        let n = self.row_count();
        let mut rows = Vec::with_capacity(n);
        for i in 0..n {
            let mut row = Vec::with_capacity(self.columns.len());
            for column in &self.columns {
                row.push(column_value(column, i));
            }
            rows.push(row);
        }
        rows
    }

    /// Render every value Postgres-style: bools as `t`/`f`, timestamps as
    /// `YYYY-MM-DD HH:MM:SS.ffffff`, NULL as `None`.
    pub fn to_text_rows(&self) -> Vec<Vec<Option<String>>> {
        self.to_text_rows_with_precision(6)
    }

    /// [`Self::to_text_rows`] with an explicit timestamp precision.
    pub fn to_text_rows_with_precision(&self, digits: usize) -> Vec<Vec<Option<String>>> {
        let n = self.row_count();
        let mut rows = Vec::with_capacity(n);
        for i in 0..n {
            let mut row = Vec::with_capacity(self.columns.len());
            for column in &self.columns {
                // Real cells render from the `f32` value itself (the
                // widened `Value::Float` route would print the exact
                // binary expansion, e.g. `0.10000000149011612`).
                if let ResultColumn::Real(v) = column {
                    row.push(v.get(i).copied().flatten().map(format_real));
                    continue;
                }
                // Borrowed-text fast path: the previous route cloned
                // the stored `String` into a `Value` and cloned it
                // again in `to_text` (two allocations per text cell);
                // one clone from the borrowed slice is exact.
                if let crate::ResultColumn::Timestamp(v) = column {
                    row.push(
                        v.get(i)
                            .copied()
                            .flatten()
                            .map(|ns| format_timestamp_ns_precision(ns, digits)),
                    );
                    continue;
                }
                match column.as_text_at(i) {
                    Some(text) => row.push(text.map(str::to_string)),
                    None => row.push(column_value(column, i).to_text()),
                }
            }
            rows.push(row);
        }
        rows
    }
}

pub(crate) fn column_value(column: &ResultColumn, i: usize) -> Value {
    match column {
        ResultColumn::Bool(v) => match v.get(i) {
            Some(Some(b)) => Value::Bool(*b),
            _ => Value::Null,
        },
        ResultColumn::Short(v) => match v.get(i) {
            Some(Some(x)) => Value::Long(i64::from(*x)),
            _ => Value::Null,
        },
        ResultColumn::Int(v) => match v.get(i) {
            Some(Some(x)) => Value::Long(i64::from(*x)),
            _ => Value::Null,
        },
        ResultColumn::Long(v) => match v.get(i) {
            Some(Some(x)) => Value::Long(*x),
            _ => Value::Null,
        },
        ResultColumn::Real(v) => match v.get(i) {
            Some(Some(x)) => Value::Float(f64::from(*x)),
            _ => Value::Null,
        },
        ResultColumn::Float(v) => match v.get(i) {
            Some(Some(x)) => Value::Float(*x),
            _ => Value::Null,
        },
        ResultColumn::Text(v) => match v.get(i) {
            Some(Some(s)) => Value::Text(s.clone()),
            _ => Value::Null,
        },
        ResultColumn::Symbol { ids, symbols, len } => {
            match symbol_text_at(symbols, *len, ids.get(i).copied().flatten()) {
                Some(s) => Value::Text(s.to_string()),
                None => Value::Null,
            }
        }
        ResultColumn::Timestamp(v) => match v.get(i) {
            Some(Some(x)) => Value::Timestamp(*x),
            _ => Value::Null,
        },
        ResultColumn::Date(v) => match v.get(i) {
            Some(Some(x)) => Value::Date(*x),
            _ => Value::Null,
        },
        ResultColumn::Time(v) => match v.get(i) {
            Some(Some(x)) => Value::Time(*x),
            _ => Value::Null,
        },
        ResultColumn::TimestampTz(v) => match v.get(i) {
            Some(Some(x)) => Value::TimestampTz(*x),
            _ => Value::Null,
        },
        ResultColumn::Interval(v) => match v.get(i) {
            Some(Some(x)) => Value::Interval(*x),
            _ => Value::Null,
        },
        ResultColumn::Numeric(v) => match v.get(i) {
            Some(Some(d)) => Value::Numeric(d.clone()),
            _ => Value::Null,
        },
        ResultColumn::Uuid(v) => match v.get(i) {
            Some(Some(u)) => Value::Uuid(*u),
            _ => Value::Null,
        },
    }
}

pub(crate) fn column_append(column: &mut ResultColumn, value: Value) -> Result<()> {
    match column {
        ResultColumn::Bool(v) => match value {
            Value::Null => v.push(None),
            Value::Bool(b) => v.push(Some(b)),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a boolean result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Short(v) => match value {
            Value::Null => v.push(None),
            Value::Long(x) => v.push(Some(checked_short(x)?)),
            Value::Float(f) => v.push(Some(checked_short(float_to_i64_round(f)?)?)),
            Value::Numeric(d) => v.push(Some(checked_short(decimal_to_i64_round(&d)?)?)),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a smallint result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Int(v) => match value {
            Value::Null => v.push(None),
            Value::Long(x) => v.push(Some(checked_int(x)?)),
            Value::Float(f) => v.push(Some(checked_int(float_to_i64_round(f)?)?)),
            Value::Numeric(d) => v.push(Some(checked_int(decimal_to_i64_round(&d)?)?)),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in an integer result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Long(v) => match value {
            Value::Null => v.push(None),
            // `i64::MIN` is a genuine long value here (the result column
            // is `Option`-based); the storage-slice sentinel only applies
            // to borrowed column data.
            Value::Long(x) => v.push(Some(x)),
            Value::Float(f) => v.push(Some(float_to_i64_round(f)?)),
            Value::Numeric(d) => v.push(Some(decimal_to_i64_round(&d)?)),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a long result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Real(v) => match value {
            Value::Null => v.push(None),
            Value::Float(f) => v.push(Some(f as f32)),
            Value::Long(x) => v.push(Some(x as f32)),
            Value::Numeric(d) => {
                let f = d.to_f64() as f32;
                v.push(Some(f))
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a real result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Float(v) => match value {
            Value::Null => v.push(None),
            // Computed NaN is a genuine value (H7); storage NULLs
            // arrive as Value::Null.
            Value::Float(f) => v.push(Some(f)),
            Value::Long(x) => v.push(Some(x as f64)),
            Value::Numeric(d) => {
                let f = d.to_f64();
                v.push(Some(f))
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a float result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Text(v) => match value {
            Value::Null => v.push(None),
            Value::Text(s) => v.push(Some(s)),
            // Any other value rendered as text (defensive; the executor
            // normally produces Text here already).
            other => v.push(other.to_text()),
        },
        ResultColumn::Symbol { ids, symbols, len } => match value {
            Value::Null => ids.push(None),
            Value::Text(s) => match symbols.resolve_within(&s, *len) {
                Some(id) => ids.push(Some(id)),
                None => {
                    return Err(Error::TypeError(format!(
                        "cannot store text {s:?} in a symbol result column: \
                         not in the dictionary snapshot"
                    )))
                }
            },
            // Any other value rendered as text, then resolved like the
            // Text arm above (defensive; executor paths that build
            // symbol columns from ids never reach this).
            other => match other
                .to_text()
                .and_then(|t| symbols.resolve_within(&t, *len))
            {
                Some(id) => ids.push(Some(id)),
                None => {
                    return Err(Error::TypeError(
                        "cannot store value in a symbol result column: \
                         not in the dictionary snapshot"
                            .to_string(),
                    ))
                }
            },
        },
        ResultColumn::Timestamp(v) => match value {
            Value::Null => v.push(None),
            Value::Timestamp(x) => v.push(if x == i64::MIN { None } else { Some(x) }),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a timestamp result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Date(v) => match value {
            Value::Null => v.push(None),
            Value::Date(x) => v.push(if x == i64::MIN { None } else { Some(x) }),
            // Sort/group/join paths that carry dates in the type-erased
            // timestamp vector re-tag here. Truncate to midnight so a
            // time-of-day can never leak into a DATE result.
            Value::Timestamp(ns) => v.push(if ns == i64::MIN {
                None
            } else {
                Some(start_of_day_ns(ns))
            }),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a date result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Time(v) => match value {
            Value::Null => v.push(None),
            // Preserve the distinct parsed 24:00:00 value (PG).
            Value::Time(x) => v.push(Some(if x == NS_PER_DAY {
                x
            } else {
                x.rem_euclid(NS_PER_DAY)
            })),
            // `TimestampVec` erases the TIME tag, so a
            // `Timestamp(NS_PER_DAY)` arriving here (e.g. via
            // DISTINCT/ORDER BY row materialisation of a TIME
            // vector) is the preserved 24:00 case; genuine
            // timestamp->time casts already wrapped to
            // `Value::Time(0)` at the scalar cast stage.
            Value::Timestamp(ns) => v.push(if ns == i64::MIN {
                None
            } else if ns == NS_PER_DAY {
                Some(ns)
            } else {
                Some(ns.rem_euclid(NS_PER_DAY))
            }),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a time result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::TimestampTz(v) => match value {
            Value::Null => v.push(None),
            Value::TimestampTz(x) => v.push(if x == i64::MIN { None } else { Some(x) }),
            Value::Timestamp(x) => v.push(if x == i64::MIN { None } else { Some(x) }),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a timestamptz result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Interval(v) => match value {
            Value::Null => v.push(None),
            Value::Interval(iv) => v.push(Some(iv)),
            Value::Long(ns) => v.push(Some(crate::sql::tz::PgInterval {
                months: 0,
                days: 0,
                ns,
            })),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in an interval result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Numeric(v) => match value {
            Value::Null => v.push(None),
            Value::Numeric(d) => v.push(Some(d)),
            Value::Long(x) => v.push(Some(Decimal::from_i64(x))),
            Value::Float(f) => v.push(Some(Decimal::from_f64(f))),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a numeric result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Uuid(v) => match value {
            Value::Null => v.push(None),
            Value::Uuid(u) => v.push(Some(u)),
            Value::Text(s) => v.push(Some(Uuid::parse(&s)?.checked()?)),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a uuid result column",
                    value_kind(&other)
                )))
            }
        },
    }
    Ok(())
}

/// Numeric→bigint conversion (PG `numeric_int8`): round half away
/// from zero, then range-check. Specials are `42804`-class type
/// errors (message wording avoids "overflow"/"division by zero" so
/// the SQLSTATE mapping stays a plain type error, as in PG the
/// *cast* of Inf fails with "cannot convert infinity to bigint"—
/// here surfaced as a type error).
pub(crate) fn decimal_to_i64_round(d: &Decimal) -> Result<i64> {
    if d.is_special() {
        return Err(Error::TypeError(format!(
            "cannot cast numeric {d} to bigint"
        )));
    }
    let rounded = d.round(0);
    let c = rounded
        .coeff_i128_at_scale(0)
        .ok_or_else(|| Error::Overflow("bigint out of range".into()))?;
    i64::try_from(c).map_err(|_| Error::Overflow("bigint out of range".into()))
}

fn value_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Long(_) => "long",
        Value::Float(_) => "double",
        Value::Text(_) => "text",
        Value::Timestamp(_) => "timestamp",
        Value::Date(_) => "date",
        Value::Time(_) => "time",
        Value::TimestampTz(_) => "timestamptz",
        Value::Interval(_) => "interval",
        Value::Numeric(_) => "numeric",
        Value::Uuid(_) => "uuid",
    }
}

/// Truncating float->long conversion with range/finiteness checks.
/// Retained only for the internal `round()`/`trunc()` function paths,
/// whose operand has already been rounded/truncated to an integral
/// float before conversion; user-visible casts use
/// [`float_to_i64_round`].
pub(crate) fn float_to_i64_trunc(f: f64) -> Result<i64> {
    if !f.is_finite() {
        // PostgreSQL: float->int of NaN/±Inf is 22003 (out of range).
        return Err(Error::Overflow("bigint out of range".into()));
    }
    // 2^63 is exactly representable; -2^63 is i64::MIN.
    if f >= 9_223_372_036_854_775_808.0 || f < -9_223_372_036_854_775_808.0 {
        return Err(Error::Overflow(format!("double {f} is out of long range")));
    }
    Ok(f.trunc() as i64)
}

/// PostgreSQL float8->int8 conversion (`dtoi8` in PG's `float.c`):
/// round to nearest, ties to even (`rint()`), then range-check the
/// *rounded* value so a value just outside the range that rounds back
/// in is accepted. NaN and infinities are errors (`rint` passes them
/// through and the range check rejects them).
pub(crate) fn float_to_i64_round(f: f64) -> Result<i64> {
    if !f.is_finite() {
        // PostgreSQL: float->int of NaN/±Inf is 22003 (out of range).
        return Err(Error::Overflow("bigint out of range".into()));
    }
    let r = f.round_ties_even();
    // 2^63 is exactly representable; -2^63 is i64::MIN.
    if r >= 9_223_372_036_854_775_808.0 || r < -9_223_372_036_854_775_808.0 {
        return Err(Error::Overflow(format!("double {f} is out of long range")));
    }
    Ok(r as i64)
}

/// The result of [`crate::Engine::execute`]: either a result set or a
/// command completion tag (Postgres-style, e.g. `INSERT`).
#[derive(Debug, Clone, PartialEq)]
pub enum QueryResult {
    /// A `SELECT` (or `INSERT... SELECT`'s inner query) result.
    Rows(ResultSet),
    /// A DDL/DML statement that produces no rows.
    Command {
        /// Command tag, e.g. `CREATE TABLE`, `INSERT`, `DROP TABLE`.
        tag: String,
        /// Rows affected (rows inserted for `INSERT`; 0 for DDL).
        rows_affected: u64,
    },
}

impl QueryResult {
    /// Rows affected for a command result, `None` for a row result.
    pub fn rows_affected(&self) -> Option<u64> {
        match self {
            QueryResult::Rows(_) => None,
            QueryResult::Command { rows_affected, .. } => Some(*rows_affected),
        }
    }

    /// The result set, if this is a row result.
    pub fn as_rows(&self) -> Option<&ResultSet> {
        match self {
            QueryResult::Rows(rs) => Some(rs),
            QueryResult::Command { .. } => None,
        }
    }
}

/// Observability for one query execution, returned by
/// [`crate::Engine::execute_with_stats`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecStats {
    /// Partitions existing for the scanned table before pruning.
    pub partitions_total: usize,
    /// Partitions actually scanned after date-range pruning (0 when an
    /// unknown-symbol predicate short-circuits the scan).
    pub partitions_scanned: usize,
    /// Rows across the scanned partitions (before filtering).
    pub rows_scanned: u64,
    /// Column files opened (on-disk tables), in first-open order, deduped.
    /// For in-memory tables this lists the referenced columns instead.
    pub columns_opened: Vec<String>,
    /// Rows materialised into a full join-output relation by the
    /// materialised join executor. Zero when the streaming join
    /// pipeline handled every join in the query (its memory is bounded
    /// by chunk size plus the build side, never by probe rows).
    pub materialised_join_rows: u64,
    /// Rows skipped by binary-search timestamp narrowing (sorted
    /// attribute) in scanned partitions.
    pub rows_skipped_by_ts_search: u64,
    /// Rows skipped by the grouped symbol index (`sym = 'X'` /
    /// `sym IN (...)` fast path) in scanned partitions.
    pub rows_skipped_by_group_index: u64,
    /// Right-side rows examined by an ASOF/LT join (binary-search probes
    /// plus candidates checked). On the direct on-disk path this stays
    /// far below the right table's row count for a small left side.
    pub asof_right_rows_examined: u64,
    /// Cooperative-cancellation token for this statement (`None` on
    /// the default library path). Internal plumbing: `ExecStats` is
    /// the mutable context already threaded through every executor
    /// entry point, so executors read the per-statement token from
    /// here instead of threading a new parameter through dozens of
    /// internal signatures. Not part of the reported statistics.
    pub(crate) cancel_token: Option<Arc<CancelToken>>,
}

impl ExecStats {
    /// The statement's cancellation token, if any.
    pub(crate) fn cancel_token(&self) -> Option<&CancelToken> {
        self.cancel_token.as_deref()
    }

    /// Fail with [`Error::Cancelled`] when the statement token was
    /// cancelled or its deadline passed. Call at chunk granularity
    /// (per partition / per chunk task), never per row.
    pub(crate) fn check_cancel(&self) -> Result<()> {
        check_token(self.cancel_token.as_deref())
    }
}

// ---------------------------------------------------------------------------
// UTC calendar helpers (proleptic Gregorian, Howard Hinnant's algorithms)
// ---------------------------------------------------------------------------

/// Nanoseconds in one UTC day.
pub(crate) const NS_PER_DAY: i64 = 86_400 * 1_000_000_000;
const NS_PER_SECOND: i64 = 1_000_000_000;

/// Days since the Unix epoch for a civil date (Hinnant's `days_from_civil`).
pub(crate) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400; // [0, 399]
    let mp = (month + 9) % 12; // [0, 11], Mar=0
    let doy = (153 * mp + 2) / 5 + day - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // [0, 146096]
    era * 146_097 + doe - 719_468
}

/// Civil date for a day count since the Unix epoch (inverse of
/// [`days_from_civil`]).
pub(crate) fn civil_from_days(z_in: i64) -> (i64, u32, u32) {
    let z = z_in + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097; // [0, 146096]
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11], Mar=0
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    (if m <= 2 { y + 1 } else { y }, m as u32, d as u32)
}

/// One-entry thread-local civil-date caches (Phase 7d item 4):
/// COPY/INSERT ingest converts the same calendar date for every
/// row in a batch, and both conversion directions are a handful
/// of i64 divisions each. Keyed exactly (packed y/m/d, resp. day
/// count); only validated in-range dates are stored, so a hit is
/// always identical to recomputing. Pure functions, no behaviour
/// change beyond speed.
fn pack_ymd(year: i64, month: i64, day: i64) -> u64 {
    ((year as u64) << 14) | ((month as u64) << 7) | (day as u64)
}

fn unpack_ymd(packed: u64) -> (i64, i64, i64) {
    (
        (packed >> 14) as i64,
        ((packed >> 7) & 0x7f) as i64,
        (packed & 0x7f) as i64,
    )
}

thread_local! {
    /// (packed y/m/d, days since epoch) of the last validated date.
    static DAYS_FROM_CIVIL_CACHE: std::cell::Cell<(u64, i64)> =
        const { std::cell::Cell::new((0, 0)) };
    /// (day count, packed y/m/d) of the last in-range conversion.
    static CIVIL_FROM_DAYS_CACHE: std::cell::Cell<(i64, u64)> =
        const { std::cell::Cell::new((i64::MAX, 0)) };
}

/// [`days_from_civil`] behind the one-entry cache plus the same
/// `Date::new` validation the fast timestamp parser applied.
/// `None` = invalid date.
fn days_from_civil_validated(year: i64, month: i64, day: i64) -> Option<i64> {
    let key = pack_ymd(year, month, day);
    if let Some(days) = DAYS_FROM_CIVIL_CACHE.with(|c| {
        let (k, d) = c.get();
        if k == key && k != 0 {
            Some(d)
        } else {
            None
        }
    }) {
        return Some(days);
    }
    Date::new(year as u16, month as u8, day as u8).ok()?;
    let days = days_from_civil(year, month, day);
    DAYS_FROM_CIVIL_CACHE.with(|c| c.set((key, days)));
    Some(days)
}

/// [`civil_from_days`] behind the one-entry cache (in-range
/// results only; out-of-range days recompute each time and keep
/// the caller's range error identical).
fn civil_from_days_cached(days: i64) -> (i64, u32, u32) {
    if let Some(packed) = CIVIL_FROM_DAYS_CACHE.with(|c| {
        let (d, p) = c.get();
        if d == days && p != 0 {
            Some(p)
        } else {
            None
        }
    }) {
        let (y, m, d) = unpack_ymd(packed);
        return (y, m as u32, d as u32);
    }
    let out = civil_from_days(days);
    if (0..=9999).contains(&out.0) {
        CIVIL_FROM_DAYS_CACHE
            .with(|c| c.set((days, pack_ymd(out.0, i64::from(out.1), i64::from(out.2)))));
    }
    out
}

/// Start (ns since epoch) of the UTC day containing `ns`.
pub(crate) fn start_of_day_ns(ns: i64) -> i64 {
    ns.div_euclid(NS_PER_DAY).saturating_mul(NS_PER_DAY)
}

/// Start (ns since epoch) of a partition date.
pub(crate) fn day_start_ns(date: Date) -> i64 {
    days_from_civil(
        i64::from(date.year()),
        i64::from(date.month()),
        i64::from(date.day()),
    )
    .saturating_mul(NS_PER_DAY)
}

/// The UTC partition date containing timestamp `ns`.
pub(crate) fn date_of_timestamp_ns(ns: i64) -> Result<Date> {
    let days = ns.div_euclid(NS_PER_DAY);
    let (year, month, day) = civil_from_days_cached(days);
    if !(0..=9999).contains(&year) {
        return Err(Error::InvalidDate(format!(
            "timestamp {ns} is outside the supported date range"
        )));
    }
    Date::new(year as u16, month as u8, day as u8)
}

/// Split `ns` into civil date and time-of-day components.
fn split_ns(ns: i64) -> (i64, u32, u32, i64, i64, i64, i64) {
    // (year, month, day, hour, minute, second, subsecond nanoseconds)
    let days = ns.div_euclid(NS_PER_DAY);
    let rem = ns.rem_euclid(NS_PER_DAY);
    let (year, month, day) = civil_from_days(days);
    let secs = rem / NS_PER_SECOND;
    let sub = rem % NS_PER_SECOND;
    (
        year,
        month,
        day,
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60,
        sub,
    )
}

/// Combine civil date/time parts into timestamp ns with exact
/// (i128) arithmetic, rejecting results outside the representable
/// range. The supported range is `(i64::MIN, i64::MAX]`: `i64::MIN`
/// is the TIMESTAMP NULL/`TIMESTAMP_NULL` sentinel, so the one
/// nanosecond that maps to it cannot be a real timestamp. (PostgreSQL
/// stores timestamps as int64 microseconds with a much wider civil
/// range and likewise rejects out-of-range input; esuyo's nanosecond
/// storage saturates at roughly 1677..2262 and must reject anything
/// beyond instead of wrapping/saturating onto another instant.)
fn timestamp_ns_from_parts(days: i64, secs: i64, sub_ns: i64, offset_ns: i64) -> Option<i64> {
    let ns = i128::from(days) * i128::from(NS_PER_DAY)
        + i128::from(secs) * i128::from(NS_PER_SECOND)
        + i128::from(sub_ns)
        - i128::from(offset_ns);
    if ns <= i128::from(i64::MIN) || ns > i128::from(i64::MAX) {
        None
    } else {
        Some(ns as i64)
    }
}

/// Parse a timestamp string to ns since the epoch (UTC). Accepts
/// `YYYY-MM-DD`, `YYYY-MM-DD HH:MM:SS[.fraction]` and the `T` separator
/// variant, with an optional trailing `Z`.
/// Fast path for the canonical `YYYY-MM-DD[ T]HH:MM:SS[.frac][Z]`
/// shape (the COPY/INSERT ingest hot loop). Returns `None` for any
/// other shape; the caller falls back to the general parser.
fn parse_timestamp_fast(text: &str) -> Option<i64> {
    let b = text.as_bytes();
    if b.len() < 19 {
        return None;
    }
    let dig = |i: usize| -> Option<i64> {
        let c = *b.get(i)?;
        if c.is_ascii_digit() {
            Some((c - b'0') as i64)
        } else {
            None
        }
    };
    let num2 = |i: usize| -> Option<i64> { Some(dig(i)? * 10 + dig(i + 1)?) };
    if b[4] != b'-'
        || b[7] != b'-'
        || (b[10] != b' ' && b[10] != b'T' && b[10] != b't')
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let year = dig(0)? * 1000 + dig(1)? * 100 + dig(2)? * 10 + dig(3)?;
    let month = num2(5)?;
    let day = num2(8)?;
    let hour = num2(11)?;
    let minute = num2(14)?;
    let second = num2(17)?;
    let mut sub_ns: i64 = 0;
    let mut idx = 19usize;
    if b.get(idx) == Some(&b'.') {
        idx += 1;
        let start = idx;
        let mut val: i64 = 0;
        let mut scale: i64 = 100_000_000;
        while let Some(c) = b.get(idx) {
            if !c.is_ascii_digit() {
                break;
            }
            if idx - start < 9 {
                val += ((c - b'0') as i64) * scale;
                scale /= 10;
            }
            idx += 1;
        }
        if idx == start || idx - start > 9 {
            return None;
        }
        sub_ns = val;
    }
    if idx < b.len() && !(b.len() - idx == 1 && (b[idx] == b'Z' || b[idx] == b'z')) {
        return None;
    }
    if !(0..24).contains(&hour) || !(0..60).contains(&minute) || !(0..60).contains(&second) {
        return None;
    }
    let days = days_from_civil_validated(year, month, day)?;
    // Out-of-range results fall through to the general parser, which
    // reports them as errors (never a saturated instant).
    timestamp_ns_from_parts(days, hour * 3600 + minute * 60 + second, sub_ns, 0)
}

pub(crate) fn parse_timestamp_ns(text: &str) -> Result<i64> {
    if let Some(ns) = parse_timestamp_fast(text.trim()) {
        return Ok(ns);
    }
    // Two PostgreSQL classes: malformed text is 22007 (via the
    // `invalid input syntax` message mapped in the wire layer);
    // well-formed text with impossible field values is 22008.
    let invalid = || Error::TypeError(format!("invalid input syntax for type timestamp: {text:?}"));
    let range = || Error::TypeError(format!("date/time field value out of range: {text:?}"));
    let text = text.trim();
    // PG supports BC dates (and years outside the i64-nanosecond
    // timestamp range); this engine's range is 1677-09-21..2262-04-11,
    // so refuse BC literals clearly as out of range (SQLSTATE 22008)
    // rather than reporting invalid syntax.
    let out_of_range = || {
        Error::TypeError(format!(
            "timestamp out of range: {text:?} (supported range is 1677-09-21 00:12:43.145224193 to 2262-04-11 23:47:16.854775807)"
        ))
    };
    // every BC suffix ends in C/c; skip the four probes otherwise.
    let bc_trimmed = if text.ends_with(['C', 'c']) {
        text.strip_suffix(" BC")
            .or_else(|| text.strip_suffix(" bc"))
            .or_else(|| text.strip_suffix(" Bc"))
            .or_else(|| text.strip_suffix(" bC"))
    } else {
        None
    };
    if bc_trimmed.is_some() {
        return Err(out_of_range());
    }
    let had_z_suffix = text.ends_with(['Z', 'z']);
    let mut text = text
        .strip_suffix('Z')
        .or_else(|| text.strip_suffix('z'))
        .unwrap_or(text);
    if had_z_suffix {
        // `Z` after a numeric offset (`12:00:00+05:30Z`) is malformed
        // input syntax in PostgreSQL, not a redundant designator:
        // refuse it instead of stripping the `Z` and accepting the
        // offset. A sign-less time field keeps the plain `Z` reading.
        let sep = match (text.find(['T', 't']), text.find(' ')) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        if sep.is_some_and(|p| text[p + 1..].bytes().any(|b| b == b'+' || b == b'-')) {
            return Err(invalid());
        }
    }
    // Trailing named UTC/GMT zone (e.g. `'2026-12-15 10:00 UTC'::timestamptz`):
    // UTC/GMT are fixed offset 0, so strip the name before parsing the wall
    // clock. Only an uppercase/mixed-case zone token is stripped.
    {
        let lower = text.to_ascii_lowercase();
        if let Some(stripped) = lower
            .strip_suffix(" utc")
            .or_else(|| lower.strip_suffix(" gmt"))
        {
            let cut = stripped.len();
            if text.len() >= cut + 4 {
                text = text[..cut].trim_end();
            }
        }
    }
    if text.is_empty() {
        return Err(invalid());
    }
    // Split date and optional time on 'T'/'t' (PostgreSQL accepts the
    // lowercase ISO separator) or the first space after the date,
    // whichever comes first: a 't' inside a later zone token is not
    // the separator.
    let t_pos = text.find(['T', 't']);
    let sp_pos = text.find(' ');
    let (date_part, time_part) = match (t_pos, sp_pos) {
        (Some(pos), _) if sp_pos.is_none_or(|sp| pos < sp) => {
            (&text[..pos], Some(&text[pos + 1..]))
        }
        (_, Some(pos)) => (&text[..pos], Some(text[pos + 1..].trim())),
        (Some(pos), None) => (&text[..pos], Some(&text[pos + 1..])),
        (None, None) => (text, None),
    };
    let mut date_fields = date_part.split('-');
    let year: i64 = date_fields
        .next()
        .and_then(|s| s.trim().parse().ok())
        .ok_or_else(invalid)?;
    let month: i64 = date_fields
        .next()
        .and_then(|s| s.trim().parse().ok())
        .ok_or_else(invalid)?;
    let day: i64 = date_fields
        .next()
        .and_then(|s| s.trim().parse().ok())
        .ok_or_else(invalid)?;
    if date_fields.next().is_some() || !(0..=9999).contains(&year) {
        return Err(invalid());
    }
    if year == 0 {
        return Err(out_of_range());
    }
    let date = Date::new(year as u16, month as u8, day as u8).map_err(|_| range())?;
    let days = days_from_civil(
        i64::from(date.year()),
        i64::from(date.month()),
        i64::from(date.day()),
    );
    let mut secs: i64 = 0;
    let mut sub_ns: i64 = 0;
    let mut offset_ns: i64 = 0;
    if let Some(time) = time_part {
        if time.is_empty() {
            return Err(invalid());
        }
        // Optional numeric timezone offset ±HH[:MM[:SS]] / ±HHMM / ±HH
        // (PG interval-style). Convert to UTC by subtracting the offset.
        let (time, offset_ns_inner) = {
            let mut found: Option<usize> = None;
            // A date with a bare numeric offset and no time-of-day
            // (`'2026-12-15 +00'::timestamptz`): the offset starts the time
            // field. Also accept the usual time+offset form.
            for (i, b) in time.bytes().enumerate() {
                if (b == b'+' || b == b'-') && (i > 0 || time.trim_start().starts_with(['+', '-']))
                {
                    found = Some(i);
                    break;
                }
            }
            match found {
                Some(pos) => {
                    let suffix = time[pos..].trim();
                    let sign: i64 = if suffix.starts_with('-') { -1 } else { 1 };
                    let body = &suffix[1..];
                    if body.is_empty() || !body.bytes().all(|b| b.is_ascii_digit() || b == b':') {
                        // A second sign (`++05:30`, `+-05:30`) or any
                        // other junk in the offset body is malformed
                        // input syntax, as PostgreSQL reports it --
                        // `i64::from_str` would otherwise accept a
                        // leading `+` on the first field.
                        return Err(invalid());
                    }
                    let parse_part =
                        |s: &str| -> Result<i64> { s.parse::<i64>().map_err(|_| invalid()) };
                    let (oh, om, os): (i64, i64, i64) = if body.contains(':') {
                        let mut it = body.split(':');
                        let h = parse_part(it.next().unwrap_or(""))?;
                        let m = match it.next() {
                            Some(s) => parse_part(s)?,
                            None => 0,
                        };
                        let s = match it.next() {
                            Some(x) => parse_part(x)?,
                            None => 0,
                        };
                        if it.next().is_some() {
                            return Err(invalid());
                        }
                        (h, m, s)
                    } else if body.len() == 4 {
                        (parse_part(&body[..2])?, parse_part(&body[2..])?, 0)
                    } else if body.len() <= 2 {
                        (parse_part(body)?, 0, 0)
                    } else {
                        return Err(invalid());
                    };
                    if !(0..24).contains(&oh) || !(0..60).contains(&om) || !(0..60).contains(&os) {
                        return Err(range());
                    }
                    let off = sign
                        .saturating_mul(
                            oh.saturating_mul(3600)
                                .saturating_add(om.saturating_mul(60))
                                .saturating_add(os),
                        )
                        .saturating_mul(NS_PER_SECOND);
                    (&time[..pos], off)
                }
                None => (time, 0),
            }
        };
        offset_ns = offset_ns_inner;
        // Offset-only time part (`+00`): midnight in that offset.
        if time.trim().is_empty() {
            return timestamp_ns_from_parts(days, 0, 0, offset_ns).ok_or_else(|| {
                Error::TypeError(format!(
                    "timestamp out of range: {text:?} (supported range is 1677-09-21 to 2262-04-11)"
                ))
            });
        }
        let mut fields = time.split(':');
        let hour: i64 = fields
            .next()
            .and_then(|s| s.trim().parse().ok())
            .ok_or_else(invalid)?;
        let minute: i64 = fields
            .next()
            .and_then(|s| s.trim().parse().ok())
            .ok_or_else(invalid)?;
        let second_field = fields.next().unwrap_or("0");
        if fields.next().is_some() {
            return Err(invalid());
        }
        let (second_str, frac_str) = match second_field.trim().split_once('.') {
            Some((s, f)) => (s, Some(f)),
            None => (second_field.trim(), None),
        };
        let second: i64 = second_str.parse().map_err(|_| invalid())?;
        secs = hour * 3600 + minute * 60 + second;
        if let Some(frac) = frac_str {
            if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid());
            }
            let mut digits = String::with_capacity(9);
            for b in frac.bytes().take(9) {
                digits.push(char::from(b));
            }
            while digits.len() < 9 {
                digits.push('0');
            }
            sub_ns = digits.parse().map_err(|_| invalid())?;
        }
        // Field ranges follow PostgreSQL's timestamp input: hour
        // 24 is accepted only as exactly 24:00:00 (second field
        // rounding to zero microseconds, as in make_timestamp),
        // and a second field of 60 (after that rounding) carries
        // into the next minute. The fast paths above decline these
        // shapes and land here, so the hot path is unchanged.
        let sec_us =
            second.saturating_mul(1_000_000) + (sub_ns as f64 / 1000.0).round_ties_even() as i64;
        if !(0..=24).contains(&hour)
            || !(0..60).contains(&minute)
            || !(0..=60_000_000).contains(&sec_us)
            || (hour == 24 && (minute != 0 || sec_us != 0))
        {
            return Err(range());
        }
    }
    timestamp_ns_from_parts(days, secs, sub_ns, offset_ns).ok_or_else(|| {
        Error::TypeError(format!(
            "timestamp out of range: {text:?} (supported range is 1677-09-21 00:12:43.145224193 to 2262-04-11 23:47:16.854775807)"
        ))
    })
}

/// Format timestamp `ns` the PostgreSQL way: `YYYY-MM-DD HH:MM:SS`
/// plus a fractional part only when needed (trailing zeros trimmed,
/// at most 6 digits — PostgreSQL timestamps are microsecond
/// precision; sub-microsecond digits are truncated).
pub(crate) fn format_timestamp_ns(ns: i64) -> String {
    format_timestamp_ns_precision(ns, 6)
}

/// Format a timestamp with an explicit maximum number of fractional
/// digits (6 or 9). Trailing zeros are trimmed and the fractional
/// part dropped when zero, matching PostgreSQL's text output; a
/// request for 9 digits is the opt-in session setting so tick data
/// can be exported without losing sub-microsecond precision (only
/// zero digits are ever dropped there). Truncation beyond `digits`
/// only ever happens by explicit request here — the caller picks
/// `digits`, the stored `i64` nanoseconds are intact.
pub(crate) fn format_timestamp_ns_precision(ns: i64, digits: usize) -> String {
    let mut out = String::with_capacity(32);
    let _ = write_timestamp_ns_precision(ns, digits, &mut out);
    out
}

/// Same bytes as [`format_timestamp_ns_precision`], written straight into
/// any `fmt::Write` (the columnar COPY encoder's shared byte buffer).
pub(crate) fn write_timestamp_ns_precision<W: std::fmt::Write + ?Sized>(
    ns: i64,
    digits: usize,
    w: &mut W,
) -> std::fmt::Result {
    let (year, month, day, hour, minute, second, sub) = split_ns(ns);
    write!(
        w,
        "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}"
    )?;
    if digits > 0 {
        // `sub` is nanoseconds within the second (0..1e9).
        let frac9 = format!("{sub:09}");
        let take = digits.min(9);
        let frac = frac9[..take].trim_end_matches('0');
        if !frac.is_empty() {
            write!(w, ".{frac}")?;
        }
    }
    Ok(())
}

/// Format a DATE (UTC-midnight ns) as `YYYY-MM-DD`, PostgreSQL's date
/// output form (no time-of-day, no fractional seconds).
pub(crate) fn format_date_ns(ns: i64) -> String {
    let (year, month, day) = civil_from_days(ns.div_euclid(NS_PER_DAY));
    format!("{year:04}-{month:02}-{day:02}")
}

/// Parse a DATE from text. PostgreSQL accepts a timestamp string in a
/// date context and takes its calendar day, so reuse the timestamp
/// parser and truncate to midnight.
pub(crate) fn parse_date_ns(text: &str) -> Result<i64> {
    // Reuse the timestamp parser for acceptance, but PostgreSQL
    // names the target type (`date`, 22007) in syntax errors on a
    // date cast; out-of-range fields keep the 22008 wording.
    parse_timestamp_ns(text)
        .map(start_of_day_ns)
        .map_err(|e| match e {
            Error::TypeError(m) if m.starts_with("invalid input syntax for type timestamp") => {
                Error::TypeError(m.replace("type timestamp", "type date"))
            }
            other => other,
        })
}

/// Split `ns` into civil components, exposed for the calendar
/// helpers in `tz`.
pub(crate) fn split_ns_pub(ns: i64) -> (i64, u32, u32, i64, i64, i64, i64) {
    split_ns(ns)
}

/// Format a TIME (ns since midnight) as `HH:MM:SS.ffffff`.
pub(crate) fn format_time_ns(ns: i64) -> String {
    format_time_ns_precision(ns, 6)
}

/// [`format_time_ns`] with an explicit fractional-digit count.
/// Trailing zeros are trimmed (and the fraction dropped when zero),
/// as in PostgreSQL's `time` output.
pub(crate) fn format_time_ns_precision(ns_in: i64, digits: usize) -> String {
    // PostgreSQL keeps the parsed value 24:00:00 distinct (it is the
    // maximum TIME); only arithmetic wraps it. Preserve exactly-24h.
    let ns = if ns_in == NS_PER_DAY {
        ns_in
    } else {
        ns_in.rem_euclid(NS_PER_DAY)
    };
    let secs = ns / NS_PER_SECOND;
    let sub = ns % NS_PER_SECOND;
    let mut out = format!(
        "{:02}:{:02}:{:02}",
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60
    );
    if digits > 0 {
        let frac9 = format!("{sub:09}");
        let take = digits.min(9);
        let frac = frac9[..take].trim_end_matches('0');
        if !frac.is_empty() {
            out.push('.');
            out.push_str(frac);
        }
    }
    out
}

/// Parse a TIME literal to ns since midnight. Accepts `HH:MM`,
/// `HH:MM:SS[.frac]`, a trailing `am`/`pm`, an optional date prefix
/// (`YYYY-MM-DD HH:MM...`, taking the time part, as PostgreSQL
/// does), and an ignored numeric offset suffix (`timetz` input is
/// treated as plain `time` — documented deviation).
pub(crate) fn parse_time_ns(text: &str) -> Result<i64> {
    let invalid = || Error::TypeError(format!("invalid input syntax for type time: {text:?}"));
    let range = || Error::TypeError(format!("date/time field value out of range: {text:?}"));
    let mut s = text.trim();
    if s.is_empty() {
        return Err(invalid());
    }
    // Datetime text: keep the part after the date separator.
    // (Only uppercase `T` here, as before: PostgreSQL rejects a
    // `T`/`t` separator in TIME input altogether, so the lowercase
    // extension for timestamps does not apply to this parser.)
    if let Some(pos) = s.find('T') {
        if s[..pos].contains('-') {
            s = &s[pos + 1..];
        }
    } else if s.len() > 10 && s.as_bytes().get(10) == Some(&b' ') && s[..10].contains('-') {
        s = s[11..].trim();
    }
    // am/pm suffix.
    let lower = s.to_ascii_lowercase();
    let (s, pm) = if let Some(stripped) = lower.strip_suffix("pm") {
        (stripped.trim_end(), true)
    } else if let Some(stripped) = lower.strip_suffix("am") {
        (stripped.trim_end(), false)
    } else {
        (s, false)
    };
    let has_ampm = lower.ends_with("pm") || lower.ends_with("am");
    // Strip an ignored numeric offset suffix (timetz-style input).
    let s = {
        let mut cut: Option<usize> = None;
        for (i, b) in s.bytes().enumerate() {
            if (b == b'+' || b == b'-') && i > 0 {
                cut = Some(i);
                break;
            }
        }
        match cut {
            Some(pos) => s[..pos].trim_end(),
            None => s,
        }
    };
    let mut fields = s.split(':');
    let hour_raw: i64 = fields
        .next()
        .ok_or_else(invalid)?
        .trim()
        .parse()
        .map_err(|_| invalid())?;
    let minute: i64 = match fields.next() {
        Some(f) => f.trim().parse().map_err(|_| invalid())?,
        None => return Err(invalid()),
    };
    let second_field = fields.next().unwrap_or("0");
    if fields.next().is_some() {
        return Err(invalid());
    }
    if !(0..60).contains(&minute) {
        return Err(range());
    }
    let (sec_s, frac_s) = match second_field.trim().split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (second_field.trim(), None),
    };
    let second: i64 = sec_s.parse().map_err(|_| invalid())?;
    if !(0..60).contains(&second) {
        return Err(range());
    }
    let mut hour = hour_raw;
    if has_ampm {
        if !(1..=12).contains(&hour) {
            return Err(range());
        }
        if pm && hour != 12 {
            hour += 12;
        } else if !pm && hour == 12 {
            hour = 0;
        }
    } else if !(0..24).contains(&hour) {
        // PostgreSQL accepts 24:00:00 as a distinct parsed value
        // (the maximum TIME); it is not wrapped here — only
        // arithmetic wraps. Keep hour = 24 so the stored value is
        // exactly NS_PER_DAY.
        if !(hour == 24
            && minute == 0
            && second == 0
            && frac_s.is_none_or(|f| f.bytes().all(|b| b == b'0')))
        {
            return Err(range());
        }
    }
    let mut sub_ns: i64 = 0;
    if let Some(frac) = frac_s {
        if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
            return Err(invalid());
        }
        let mut scale: i64 = 100_000_000;
        for b in frac.bytes().take(9) {
            sub_ns += i64::from(b - b'0') * scale;
            scale /= 10;
        }
    }
    Ok((hour * 3600 + minute * 60 + second) * NS_PER_SECOND + sub_ns)
}

/// Format a TIMESTAMPTZ instant in `zone` the PostgreSQL way:
/// `YYYY-MM-DD HH:MM:SS.ffffff±HH[:MM[:SS]]`.
pub(crate) fn format_timestamptz_ns(ns: i64, zone: crate::sql::tz::Zone) -> String {
    format_timestamptz_ns_precision(ns, zone, 6)
}

/// Format an exact i128 wall reading the way
/// [`format_timestamp_ns_precision`] formats an in-range one. Only
/// the range-edge window (within one zone offset of either end)
/// produces a wall reading outside the `i64` instant range; the
/// civil date still fits an `i64` day count there, so the split is
/// exact. The fractional part follows the same rule (trailing
/// zeros trimmed, at most `digits` digits).
fn format_wall128_precision(wall128: i128, digits: usize) -> String {
    let days = wall128.div_euclid(i128::from(NS_PER_DAY)) as i64;
    let rem = wall128.rem_euclid(i128::from(NS_PER_DAY)) as i64;
    let (year, month, day) = civil_from_days(days);
    let secs = rem / NS_PER_SECOND;
    let sub = rem % NS_PER_SECOND;
    let mut out = format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}",
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60
    );
    if digits > 0 {
        let frac9 = format!("{sub:09}");
        let take = digits.min(9);
        let frac = frac9[..take].trim_end_matches('0');
        if !frac.is_empty() {
            out.push_str(&format!(".{frac}"));
        }
    }
    out
}

/// Format a TIMESTAMPTZ instant's exact wall reading in `zone`
/// (saturating only where the i128 form is not used, i.e. never on
/// the display paths): the in-range reading takes the plain
/// formatter, an edge reading falls outside the `i64` instant
/// range and is formatted exactly instead of clamped onto the
/// range end.
fn format_timestamptz_wall(ns: i64, zone: &crate::sql::tz::Zone, digits: usize) -> String {
    let off = zone.offset_at(ns);
    let wall128 = i128::from(ns) + i128::from(off) * 1_000_000_000;
    match i64::try_from(wall128) {
        Ok(wall) => format_timestamp_ns_precision(wall, digits),
        Err(_) => format_wall128_precision(wall128, digits),
    }
}

/// [`format_timestamptz_ns`] with an explicit fractional-digit count.
pub(crate) fn format_timestamptz_ns_precision(
    ns: i64,
    zone: crate::sql::tz::Zone,
    digits: usize,
) -> String {
    let base = format_timestamptz_wall(ns, &zone, digits);
    format!(
        "{base}{}",
        crate::sql::tz::format_offset(zone.offset_at(ns))
    )
}

/// Trim a `.ffffff` fractional suffix the PostgreSQL JSON-way: trailing
/// zeros removed, and the suffix dropped entirely when zero.
fn trim_fraction(base: &str) -> String {
    if let Some((head, frac)) = base.split_once('.') {
        let trimmed = frac.trim_end_matches('0');
        if trimmed.is_empty() {
            return head.to_string();
        }
        return format!("{head}.{trimmed}");
    }
    base.to_string()
}

/// PostgreSQL JSON/ISO rendering of a plain timestamp:
/// `YYYY-MM-DDTHH:MM:SS[.fraction]`.
pub(crate) fn format_timestamp_iso(ns: i64) -> String {
    let base = format_timestamp_ns_precision(ns, 6);
    trim_fraction(&base).replacen(' ', "T", 1)
}

/// PostgreSQL JSON rendering of a `TIME`: `HH:MM:SS[.fraction]`.
pub(crate) fn format_time_iso(ns: i64) -> String {
    trim_fraction(&format_time_ns(ns))
}

/// PostgreSQL JSON rendering of a `TIMESTAMPTZ` instant in `zone`:
/// `YYYY-MM-DDTHH:MM:SS[.fraction]±HH:MM[:SS]` — always a colon-form
/// offset, as `to_json`/`to_jsonb`/`row_to_json` produce.
pub(crate) fn format_timestamptz_iso(ns: i64, zone: crate::sql::tz::Zone) -> String {
    let wall128 = zone.utc_to_wall128(ns);
    let mut out = match i64::try_from(wall128) {
        Ok(wall) => format_timestamp_iso(wall),
        Err(_) => trim_fraction(&format_wall128_precision(wall128, 6)).replacen(' ', "T", 1),
    };
    let off = crate::sql::tz::format_offset(zone.offset_at(ns));
    if off.len() == 3 {
        // `+HH` -> `+HH:00` (JSON always carries minutes).
        out.push_str(&off);
        out.push_str(":00");
    } else {
        out.push_str(&off);
    }
    out
}

/// Whether a timestamp text carries an explicit zone designator
/// (trailing `Z` or a numeric offset after the time part).
pub(crate) fn text_has_zone_offset(text: &str) -> bool {
    let t = text.trim();
    if t.ends_with(['Z', 'z']) {
        return true;
    }
    // Named fixed zones accepted by PostgreSQL timestamp input.
    let lower = t.to_ascii_lowercase();
    if lower.ends_with(" utc") || lower.ends_with(" gmt") {
        return true;
    }
    // Offset sign must appear after the time separator (`T`, `t` or
    // space, whichever comes first; or start the time field, as in
    // `'2026-12-15 +00'`).
    let sep = match (t.find(['T', 't']), t.find(' ')) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };
    let Some(start) = sep.map(|p| p + 1) else {
        // No date/time separator: a date-only string (`YYYY-MM-DD`,
        // whose hyphens are field separators, not signs) carries no
        // offset designator and reads in the session zone, as
        // PostgreSQL does. A `+` offset glued straight onto the
        // date is handled by the caller before this classifier is
        // consulted for the wall-time route.
        return false;
    };
    let rest = &t[start..];
    rest.bytes().any(|b| b == b'+' || b == b'-')
}

/// Parse a spaced numeric offset token from a timestamptz literal
/// (`+05:30`, `-0500`, `+05`) as written (ISO-east, literal
/// rule) into nanoseconds. `None` when not that shape.
fn parse_iso_offset_token_ns(tok: &str) -> Option<i64> {
    let (sign, body) = match tok.strip_prefix('-') {
        Some(r) => (-1i64, r),
        None => (1i64, tok.strip_prefix('+')?),
    };
    if body.is_empty() {
        return None;
    }
    let (h, m, sec): (i64, i64, i64) = if body.contains(':') {
        let mut it = body.split(':');
        let h: i64 = it.next()?.parse().ok()?;
        let m: i64 = it.next()?.parse().ok()?;
        let sec: i64 = match it.next() {
            Some(x) => x.parse().ok()?,
            None => 0,
        };
        if it.next().is_some() {
            return None;
        }
        (h, m, sec)
    } else if body.len() == 4 && body.bytes().all(|b| b.is_ascii_digit()) {
        (body[..2].parse().ok()?, body[2..].parse().ok()?, 0)
    } else if body.len() <= 2 && body.bytes().all(|b| b.is_ascii_digit()) {
        (body.parse().ok()?, 0, 0)
    } else {
        return None;
    };
    if !(0..24).contains(&h) || !(0..60).contains(&m) || !(0..60).contains(&sec) {
        return None;
    }
    Some(sign * (h * 3600 + m * 60 + sec) * NS_PER_SECOND)
}

/// Parse a TIMESTAMPTZ literal: with an explicit offset/`Z` the
/// instant is direct; without one the wall time is read in `zone`
/// (PostgreSQL session-zone rule), with PostgreSQL DST resolution
/// (second occurrence in an overlap).
///
/// A *spaced* trailing token is a zone designator:
/// numeric tokens stay ISO-east as written (`00:00:00 +05:30`),
/// while named tokens are zone names with POSIX signs
/// (`00:00:00 UTC+3` is UTC−03, `00:00:00 America/New_York` reads
/// the wall time in that zone). Attached numeric offsets keep the
/// existing east reading via [`parse_timestamp_ns`].
/// single-pass attached-offset classifier for the
/// fast path. Returns true exactly when the condition held:
/// `text_has_zone_offset(trimmed)` and the last whitespace token
/// is not a standalone `+`/`-` designator or `Z`/`z`. One forward
/// byte pass collects first-`T`, first-` `, last-whitespace and
/// sign-after-time-start — the facts `text_has_zone_offset` and
/// the `rfind` token probe derived from separate scans.
/// Non-ASCII text keeps the two-scan logic verbatim
/// (unicode whitespace handling); equivalence of the ASCII pass
/// is pinned by the 200k-case differential fuzz in `mod tests`.
fn attached_offset_fast(text: &str) -> bool {
    let trimmed = text.trim();
    if !trimmed.is_ascii() {
        if !text_has_zone_offset(trimmed) {
            return false;
        }
        return match trimmed.rfind(|c: char| c.is_whitespace()) {
            Some(sp) => {
                let tok = trimmed[sp..].trim_start();
                !(tok.starts_with(['+', '-'])
                    || tok.eq_ignore_ascii_case("z")
                    || tok.chars().next().is_some_and(|c| c.is_alphabetic()))
            }
            None => true,
        };
    }
    let b = trimmed.as_bytes();
    let ends_z = matches!(b.last(), Some(b'Z' | b'z'));
    let mut first_t: Option<usize> = None;
    let mut first_space: Option<usize> = None;
    let mut last_ws: Option<usize> = None;
    for (i, &c) in b.iter().enumerate() {
        match c {
            b'T' | b't' => {
                if first_t.is_none() {
                    first_t = Some(i);
                }
            }
            b' ' => {
                if first_space.is_none() {
                    first_space = Some(i);
                }
                last_ws = Some(i);
            }
            b'\t' | b'\n' | 0x0b | 0x0c | b'\r' => {
                last_ws = Some(i);
            }
            _ => {}
        }
    }
    // Mirror `text_has_zone_offset`: with no `T`/`t`/space separator
    // there is no time field, so a sign in the date fields (the
    // hyphens of `YYYY-MM-DD`) is not an offset sign. The separator
    // is whichever of `T`/`t` and space comes first.
    let time_start = match (first_t, first_space) {
        (Some(a), Some(b)) => Some(a.min(b) + 1),
        (Some(p), None) => Some(p + 1),
        (None, Some(p)) => Some(p + 1),
        (None, None) => None,
    };
    let has_sign = match time_start {
        Some(start) => b
            .iter()
            .enumerate()
            .any(|(i, &c)| i > start && (c == b'+' || c == b'-')),
        None => false,
    };
    if !(ends_z || has_sign) {
        return false;
    }
    match last_ws {
        None => true,
        Some(sp) => {
            let tok = &b[sp + 1..];
            // An alphabetic last token is a named zone designator
            // (`... PST`, `... UTC+3`, `... America/New_York`): the
            // spaced-token scan below reads it (POSIX signs inside
            // the name included), the direct wall parse cannot.
            !(tok.first().is_some_and(|c| c.is_ascii_alphabetic())
                || tok.first() == Some(&b'+')
                || tok.first() == Some(&b'-')
                || tok.eq_ignore_ascii_case(b"z"))
        }
    }
}

/// fast path for the dominant timestamptz text shape
/// `YYYY-MM-DD[ T]HH:MM:SS[.frac][Z|z|±HH[:MM[:SS]]|±HHMM]` and
/// the offset-less form (read in `zone`): one pass over the bytes,
/// zero allocation, returning `None` for ANY deviation so the
/// caller falls through to the full parser below (which then
/// reproduces results and errors byte-identically for every
/// other shape, including all error cases). Accepted ranges
/// mirror the general parser's (hour<24, min/sec<60, offset
/// h<24 m/s<60, leap-aware day validation, year != 0); anything
/// outside them is a `None`, never a converted instant.
fn parse_timestamptz_fast(text: &str, zone: &crate::sql::tz::Zone) -> Option<i64> {
    if !text.is_ascii() {
        return None;
    }
    let b = text.as_bytes();
    let mut lo = 0usize;
    let mut hi = b.len();
    while lo < hi && matches!(b[lo], b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r') {
        lo += 1;
    }
    while hi > lo && matches!(b[hi - 1], b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r') {
        hi -= 1;
    }
    let b = &b[lo..hi];
    if b.len() < 19 {
        return None;
    }
    let dig = |i: usize| -> Option<i64> {
        let c = *b.get(i)?;
        if c.is_ascii_digit() {
            Some((c - b'0') as i64)
        } else {
            None
        }
    };
    let num2 = |i: usize| -> Option<i64> { Some(dig(i)? * 10 + dig(i + 1)?) };
    if b[4] != b'-'
        || b[7] != b'-'
        || (b[10] != b' ' && b[10] != b'T' && b[10] != b't')
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let year = dig(0)? * 1000 + dig(1)? * 100 + dig(2)? * 10 + dig(3)?;
    if year == 0 {
        return None;
    }
    let month = num2(5)?;
    let day = num2(8)?;
    let hour = num2(11)?;
    let minute = num2(14)?;
    let second = num2(17)?;
    if !(0..24).contains(&hour) || !(0..60).contains(&minute) || !(0..60).contains(&second) {
        return None;
    }
    let mut sub_ns: i64 = 0;
    let mut idx = 19usize;
    if b.get(idx) == Some(&b'.') {
        idx += 1;
        let start = idx;
        let mut val: i64 = 0;
        let mut scale: i64 = 100_000_000;
        while let Some(c) = b.get(idx) {
            if !c.is_ascii_digit() {
                break;
            }
            if idx - start < 9 {
                val += ((c - b'0') as i64) * scale;
                scale /= 10;
            }
            idx += 1;
        }
        if idx == start || idx - start > 9 {
            return None;
        }
        sub_ns = val;
    }
    let days = days_from_civil_validated(year, month, day)?;
    let secs = hour * 3600 + minute * 60 + second;
    if idx == b.len() {
        // Offset-less: wall time read in the session zone.
        let wall = timestamp_ns_from_parts(days, secs, sub_ns, 0)?;
        return Some(zone.wall_to_utc(wall));
    }
    match b[idx] {
        b'Z' | b'z' => {
            if idx + 1 == b.len() {
                timestamp_ns_from_parts(days, secs, sub_ns, 0)
            } else {
                None
            }
        }
        b'+' | b'-' => {
            let sign: i64 = if b[idx] == b'-' { -1 } else { 1 };
            let rest = &b[idx + 1..];
            let (oh, om, os, used): (i64, i64, i64, usize) = if rest.len() >= 5
                && rest[2] == b':'
                && rest[0].is_ascii_digit()
                && rest[1].is_ascii_digit()
                && rest[3].is_ascii_digit()
                && rest[4].is_ascii_digit()
            {
                let h = (rest[0] - b'0') as i64 * 10 + (rest[1] - b'0') as i64;
                let m = (rest[3] - b'0') as i64 * 10 + (rest[4] - b'0') as i64;
                if rest.len() == 5 {
                    (h, m, 0, 5)
                } else if rest.len() == 8
                    && rest[5] == b':'
                    && rest[6].is_ascii_digit()
                    && rest[7].is_ascii_digit()
                {
                    let s = (rest[6] - b'0') as i64 * 10 + (rest[7] - b'0') as i64;
                    (h, m, s, 8)
                } else {
                    return None;
                }
            } else if rest.len() == 4 && rest.iter().all(|c| c.is_ascii_digit()) {
                let h = (rest[0] - b'0') as i64 * 10 + (rest[1] - b'0') as i64;
                let m = (rest[2] - b'0') as i64 * 10 + (rest[3] - b'0') as i64;
                (h, m, 0, 4)
            } else if rest.len() == 2 && rest.iter().all(|c| c.is_ascii_digit()) {
                let h = (rest[0] - b'0') as i64 * 10 + (rest[1] - b'0') as i64;
                (h, 0, 0, 2)
            } else {
                return None;
            };
            if used != rest.len()
                || !(0..24).contains(&oh)
                || !(0..60).contains(&om)
                || !(0..60).contains(&os)
            {
                return None;
            }
            let offset_ns = sign * (oh * 3600 + om * 60 + os) * NS_PER_SECOND;
            timestamp_ns_from_parts(days, secs, sub_ns, offset_ns)
        }
        _ => None,
    }
}

/// A numeric offset glued straight onto a date-only text
/// (`2024-03-10+05:30`): PostgreSQL reads midnight at that offset.
/// Only a `+` suffix qualifies (a `-` there is a field separator
/// continuation and invalid input syntax in PostgreSQL), the text
/// carries no time separator, the suffix parses as a whole ISO
/// offset token, and the prefix parses as a date on its own. Any
/// other shape is `None` and the caller falls through unchanged.
/// The qualifying `+` is the first sign after the date fields (a
/// leading `+` on a signed year is not it) and the offset body
/// after it is digits/colons alone: a second sign (`++05:30`,
/// `+-05:30`) or trailing junk after the offset (`+05:30+`,
/// `+05:30Z`) is malformed input PostgreSQL refuses, not an
/// offset glued to a longer prefix.
fn parse_date_attached_offset_ns(text: &str) -> Option<i64> {
    let t = text.trim();
    if t.bytes()
        .any(|b| b == b' ' || b == b'T' || b == b't' || b.is_ascii_whitespace())
    {
        return None;
    }
    let i = t
        .bytes()
        .enumerate()
        .skip(1)
        .find(|(_, b)| *b == b'+')
        .map(|(i, _)| i)?;
    let body = &t[i + 1..];
    if body.is_empty() || body.bytes().any(|b| !b.is_ascii_digit() && b != b':') {
        return None;
    }
    let off_ns = parse_iso_offset_token_ns(&t[i..])?;
    let wall = parse_timestamp_ns(&t[..i]).ok()?;
    Some(wall.saturating_sub(off_ns))
}

pub(crate) fn parse_timestamptz_ns(text: &str, zone: crate::sql::tz::Zone) -> Result<i64> {
    if let Some(ns) = parse_timestamptz_fast(text, &zone) {
        return Ok(ns);
    }
    if let Some(ns) = parse_date_attached_offset_ns(text) {
        return Ok(ns);
    }
    let trimmed = text.trim();
    // attached-offset fast path,
    // classifier single-pass: text COPY and multi-row VALUES
    // literals carry the offset attached to the time
    // (`... 12:00:00+00`). When an explicit offset is present and
    // the last whitespace token is not a standalone designator
    // (does not start with `+`/`-`, not `Z`/`z`), the token scan
    // below can only fall through to `parse_timestamp_ns(text)` —
    // take it directly. Standalone tokens (`...+05:30`, `... Z`,
    // `... PST`, `... BC`) keep the full scan below unchanged.
    if attached_offset_fast(text) {
        return parse_timestamp_ns(text);
    }
    if let Some(sp) = trimmed.rfind(|c: char| c.is_whitespace()) {
        let (head, tok) = (&trimmed[..sp], trimmed[sp..].trim_start());
        if !head.is_empty() && !tok.is_empty() {
            if tok.eq_ignore_ascii_case("BC") {
                return Err(Error::TypeError(format!(
                    "timestamp out of range: {trimmed:?} (supported range is 1677-09-21 00:12:43.145224193 to 2262-04-11 23:47:16.854775807)"
                )));
            }
            if let Some(off_ns) = parse_iso_offset_token_ns(tok) {
                if let Ok(wall) = parse_timestamp_ns(head) {
                    return Ok(wall.saturating_sub(off_ns));
                }
            } else if tok == "Z" || tok == "z" {
                // A spaced `Z`/`z` after a head that already carries
                // a numeric offset (`12:00:00+05:30 Z`) is malformed
                // input syntax in PostgreSQL, not a redundant
                // designator: refuse it through the general parser
                // below (the same guard `parse_timestamp_ns` applies
                // to the attached `+05:30Z` form), for every date/
                // time separator (`T`, `t` and space alike). Only a
                // sign-less head keeps the plain `Z` reading.
                if !text_has_zone_offset(head) {
                    if let Ok(wall) = parse_timestamp_ns(head) {
                        return Ok(wall);
                    }
                }
            } else if (tok.as_bytes()[0].is_ascii_alphabetic() || tok.starts_with('<'))
                && !text_has_zone_offset(head)
            {
                if let Ok(wall) = parse_timestamp_ns(head) {
                    let z = crate::sql::tz::parse_zone_explicit(tok)?;
                    return Ok(z.wall_to_utc(wall));
                }
            }
        }
    }
    if text_has_zone_offset(text) {
        return parse_timestamp_ns(text);
    }
    let wall = parse_timestamp_ns(text)?;
    Ok(zone.wall_to_utc(wall))
}

/// Add whole days to a DATE. The stored bytes stay UTC-midnight ns; only
/// the day count changes (no time-of-day is ever introduced).
pub(crate) fn date_add_days(ns: i64, days: i64) -> Result<i64> {
    let out = i128::from(ns) + i128::from(days) * i128::from(NS_PER_DAY);
    let out = i64::try_from(out).map_err(|_| Error::Overflow("date out of range".into()))?;
    if out == i64::MIN {
        return Err(Error::Overflow("date out of range".into()));
    }
    Ok(out)
}

/// PostgreSQL `date - date` returns `integer`: the whole-day difference.
pub(crate) fn date_diff_days(a: i64, b: i64) -> Result<i64> {
    let days = (i128::from(a) - i128::from(b)) / i128::from(NS_PER_DAY);
    i64::try_from(days).map_err(|_| Error::Overflow("date difference overflowed".into()))
}

/// Days offset used by PostgreSQL's binary date format (2000-01-01 is day 0).
const PG_DATE_EPOCH_DAYS: i64 = 10_957;

/// Encode a DATE as PostgreSQL's 4-byte binary date (days since 2000-01-01).
pub(crate) fn date_to_pg_days(ns: i64) -> i32 {
    (ns.div_euclid(NS_PER_DAY) - PG_DATE_EPOCH_DAYS) as i32
}

/// Decode PostgreSQL's 4-byte binary date into UTC-midnight ns.
pub(crate) fn pg_days_to_date_ns(days: i32) -> Result<i64> {
    (i64::from(days) + PG_DATE_EPOCH_DAYS)
        .checked_mul(NS_PER_DAY)
        .filter(|ns| *ns != i64::MIN)
        .ok_or_else(|| Error::TypeError("date out of range".into()))
}

/// ISO-week bucket start (wall reading `v`, nanoseconds) on the
/// epoch-anchored Monday grid: `weeks` consecutive ISO weeks per
/// bucket, stepping from Monday 1969-12-29 (epoch day -3) for
/// `weeks > 1`. This is the one shared week-bucket helper: `SAMPLE
/// BY 1w`/`2w`/..., `date_trunc('week', ...)` (the `weeks = 1` case)
/// and the week-spelled bucket functions (`timestamp_floor('1w')`,
/// `xbar('1 week')`, `time_bucket('1 week')`) all floor through it,
/// so every week bucket agrees by construction. Origin-anchored
/// grids (`date_bin`) and anchor-relative grids (`FROM`-anchored or
/// `ALIGN TO FIRST OBSERVATION` SAMPLE BY) deliberately do not use
/// it. `weeks <= 0` degenerates to the day floor.
pub(crate) fn iso_week_bucket_start_i128(v: i128, weeks: i128) -> i128 {
    let day_ns = i128::from(NS_PER_DAY);
    let days = v.div_euclid(day_ns);
    if weeks <= 0 {
        return days * day_ns;
    }
    // Epoch day 0 (1970-01-01) was a Thursday: Monday = 3 with Mon=0.
    let monday = days - (days + 3).rem_euclid(7);
    let step_days = weeks.saturating_mul(7);
    let bucket_monday = -3 + (monday + 3).div_euclid(step_days) * step_days;
    bucket_monday * day_ns
}

/// `date_trunc(unit, ts)` (UTC) with PostgreSQL semantics for
/// `second`/`minute`/`hour`/`day`/`week`/`month`/`quarter`/`year`
/// (plurals accepted, as in PG).  `week` truncates to Monday of the
/// ISO week (PG `date_trunc('week',...)`), `quarter` to the first
/// day of the calendar quarter.
pub(crate) fn date_trunc_ns(unit: &str, ns: i64) -> Result<i64> {
    let out = date_trunc_i128(unit, i128::from(ns))?;
    // A truncation below the representable range (e.g. millennium of
    // 1999 is 1001-01-01, century of 1678 is 1601-01-01) is reported
    // the way every other out-of-range result in this engine is --
    // `make_timestamp`, literal parsing and date arithmetic all raise
    // `timestamp out of range` (22008) instead of saturating onto
    // i64::MIN, the NULL sentinel (which rendered as SQL NULL), or
    // wrapping. i64::MIN itself is the sentinel, never a value.
    if out <= i128::from(i64::MIN) || out > i128::from(i64::MAX) {
        return Err(Error::TypeError(format!(
            "timestamp out of range: date_trunc({:?}, {})",
            unit.trim().to_ascii_lowercase(),
            format_timestamp_ns(ns)
        )));
    }
    Ok(out as i64)
}

/// `date_trunc` on an i128 wall reading, with no range check: the
/// zoned path uses it only where the wall reading itself falls
/// outside the i64 instant range near the edges (within one zone
/// offset of either end), and range-checks the converted-back
/// instant instead.
pub(crate) fn date_trunc_i128(unit: &str, v: i128) -> Result<i128> {
    let unit = unit.trim().to_ascii_lowercase();
    let days_i64 = v.div_euclid(i128::from(NS_PER_DAY)) as i64;
    let out: i128 = match unit.as_str() {
        "microsecond" | "microseconds" => v - v.rem_euclid(1_000),
        "millisecond" | "milliseconds" => v - v.rem_euclid(1_000_000),
        "second" | "seconds" => v - v.rem_euclid(i128::from(NS_PER_SECOND)),
        "minute" | "minutes" => v - v.rem_euclid(60 * i128::from(NS_PER_SECOND)),
        "hour" | "hours" => v - v.rem_euclid(3600 * i128::from(NS_PER_SECOND)),
        "day" | "days" => v.div_euclid(i128::from(NS_PER_DAY)) * i128::from(NS_PER_DAY),
        "week" | "weeks" => iso_week_bucket_start_i128(v, 1),
        "month" | "months" | "quarter" | "quarters" | "year" | "years" => {
            let (year, month, _) = civil_from_days(days_i64);
            let (ty, tm) = match unit.as_str() {
                "year" | "years" => (year, 1),
                "quarter" | "quarters" => (year, (i64::from(month) - 1) / 3 * 3 + 1),
                _ => (year, i64::from(month)),
            };
            i128::from(days_from_civil(ty, tm, 1)) * i128::from(NS_PER_DAY)
        }
        // PostgreSQL decade/century/millennium: truncate the year to
        // the start of the period containing it. Centuries and
        // millennia are 1-based (2001–2100 is the 21st century), so
        // the boundary year is `floor((year-1)/span)*span + 1`.
        "decade" | "decades" | "century" | "centuries" | "millennium" | "millennia" => {
            let (year, _, _) = civil_from_days(days_i64);
            let ty = match unit.as_str() {
                "decade" | "decades" => year.div_euclid(10) * 10,
                "century" | "centuries" => (year - 1).div_euclid(100) * 100 + 1,
                _ => (year - 1).div_euclid(1_000) * 1_000 + 1,
            };
            i128::from(days_from_civil(ty, 1, 1)) * i128::from(NS_PER_DAY)
        }
        other => {
            return Err(Error::Unsupported(format!(
                "date_trunc unit {other:?} \
                 (supported: microsecond, millisecond, second, minute, hour, day, week, \
                  month, quarter, year, decade, century, millennium)"
            )));
        }
    };
    Ok(out)
}

/// A parsed `extract(part FROM ts)` field.
///
/// Parsing used to happen inside the per-row loop (`extract_part_ns`
/// lowercased and allocated a `String` for every row of a 1B-row scan).
/// Callers that evaluate `extract` over a column resolve the part once
/// per chunk into this enum and then call [`ExtractPart::apply`] per row.
/// `extract_part_ns` is retained for the scalar/generic paths with the
/// exact same results and error text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExtractPart {
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
    /// PostgreSQL `dow`: Sunday = 0.. Saturday = 6.
    Dow,
    /// PostgreSQL `isodow`: Monday = 1.. Sunday = 7.
    IsoDow,
    /// Day of year, 1-based.
    Doy,
    /// ISO week number, 1..53.
    Week,
    /// ISO week-numbering year.
    IsoYear,
    /// Calendar quarter, 1..4.
    Quarter,
    /// The seconds field times 1000, as PostgreSQL (fractional fields are
    /// handled by `extract_float_field` on the vector path).
    Milliseconds,
    /// The seconds field times 1 000 000, as PostgreSQL.
    Microseconds,
    /// `floor(astronomical_year / 10)`, as PostgreSQL.
    Decade,
    /// Calendar century of the astronomical year, as PostgreSQL:
    /// `(y-1)/100+1` for `y > 0`, `floor((y-1)/100)` otherwise.
    Century,
    /// Calendar millennium, analogous to [`ExtractPart::Century`].
    Millennium,
}

/// PostgreSQL display year for an astronomical year: years ≤ 0 are
/// BC, so astronomical −43 displays as −44 (44 BC), 0 as −1 (1 BC).
#[inline]
pub(crate) fn display_year_of(astro_year: i64) -> i64 {
    if astro_year <= 0 {
        astro_year - 1
    } else {
        astro_year
    }
}

#[inline]
pub(crate) fn century_of(year: i64) -> i64 {
    // `year` is the astronomical year (0 = 1 BC). Oracle-verified
    // 1 BC → −1, 100 BC → −1, 101 BC → −2.
    if year > 0 {
        (year - 1) / 100 + 1
    } else {
        (year - 1).div_euclid(100)
    }
}

#[inline]
fn millennium_of(year: i64) -> i64 {
    if year > 0 {
        (year - 1) / 1000 + 1
    } else {
        (year - 1).div_euclid(1000)
    }
}

/// PostgreSQL `extract(julian …)`: days since the Julian epoch
/// with the day starting at midnight — for unix day `d`
/// and within-day fraction `f`, `d + 2440588 + f`. Applied to the
/// wall-clock reading for timestamptz (session zone), to the naive
/// reading for timestamp/date.
pub(crate) fn pg_julian(ns: i64) -> f64 {
    ns.div_euclid(NS_PER_DAY) as f64
        + 2_440_588.0
        + ns.rem_euclid(NS_PER_DAY) as f64 / NS_PER_DAY as f64
}

/// Exact PostgreSQL `extract(julian FROM...)` numeric result.
///
/// PostgreSQL computes `numeric_add(date2j, numeric_div(time_usec,
/// 86400000000))` where `select_div_scale` uses base-10000 digit
/// groups and at least 16 significant digits. Reproduce that scale
/// and rounding directly so the displayed numeric has the same
/// fractional digits as PG 18 (28 for midnight, 20 or 24 depending
/// on the leading digit of the time field). `date_only` returns the
/// bare integer day (dscale 0), matching `extract(julian FROM date)`.
pub(crate) fn pg_julian_numeric(ns: i64, date_only: bool) -> Decimal {
    let day = ns.div_euclid(NS_PER_DAY) + 2_440_588;
    if date_only {
        return Decimal::from_i128(i128::from(day));
    }
    // PostgreSQL TIMESTAMP stores microseconds; the time-of-day
    // numerator is the positive microsecond count within the day.
    let rem_ns = ns.rem_euclid(NS_PER_DAY);
    let time_usec = (rem_ns / 1_000) as i128;
    const DENOM: i128 = 86_400_000_000; // SECS_PER_DAY * 1_000_000
                                        // Base-10000 weight/first digit of the denominator 86400000000
                                        // is weight 2, first digit 864. For the numerator, derive the
                                        // leading group from its decimal digit count.
    let digits = if time_usec == 0 {
        0usize
    } else {
        time_usec.to_string().len()
    };
    let (weight1, firstdigit1) = if digits == 0 {
        (0i32, 0i128)
    } else {
        let w = ((digits - 1) / 4) as i32;
        let lead_len = (digits - 1) % 4 + 1;
        let scale = 10i128.pow((digits - lead_len) as u32);
        (w, time_usec / scale)
    };
    let mut qweight = weight1 - 2;
    if firstdigit1 <= 864 {
        qweight -= 1;
    }
    let rscale = (16 - qweight * 4).clamp(0, 28) as usize;
    // Long division of time_usec / DENOM to rscale fractional digits,
    // rounded half away from zero (PG numeric division rounding).
    let mut rem = time_usec;
    let mut frac: Vec<u8> = Vec::with_capacity(rscale);
    for _ in 0..rscale {
        rem *= 10;
        let d = (rem / DENOM) as u8;
        rem %= DENOM;
        frac.push(b'0' + d);
    }
    let mut int_day = day;
    if rem * 2 >= DENOM {
        let mut carry = true;
        for b in frac.iter_mut().rev() {
            if *b == b'9' {
                *b = b'0';
            } else {
                *b += 1;
                carry = false;
                break;
            }
        }
        if carry {
            int_day += 1;
        }
    }
    let frac_str = std::str::from_utf8(&frac).unwrap_or("0");
    let text = format!("{int_day}.{frac_str}");
    Decimal::parse(&text).unwrap_or_else(|_| Decimal::from_i128(i128::from(int_day)))
}

impl ExtractPart {
    /// Parse a field name. Case-insensitive and whitespace-tolerant,
    /// matching the legacy `trim().to_ascii_lowercase()` behaviour. The
    /// success path allocates nothing; the error message is built only
    /// on the error path.
    pub(crate) fn parse(part: &str) -> std::result::Result<Self, String> {
        let p = part.trim();
        if p.eq_ignore_ascii_case("year") || p.eq_ignore_ascii_case("years") {
            Ok(ExtractPart::Year)
        } else if p.eq_ignore_ascii_case("month") || p.eq_ignore_ascii_case("months") {
            Ok(ExtractPart::Month)
        } else if p.eq_ignore_ascii_case("day") || p.eq_ignore_ascii_case("days") {
            Ok(ExtractPart::Day)
        } else if p.eq_ignore_ascii_case("hour") || p.eq_ignore_ascii_case("hours") {
            Ok(ExtractPart::Hour)
        } else if p.eq_ignore_ascii_case("minute") || p.eq_ignore_ascii_case("minutes") {
            Ok(ExtractPart::Minute)
        } else if p.eq_ignore_ascii_case("second") || p.eq_ignore_ascii_case("seconds") {
            Ok(ExtractPart::Second)
        } else if p.eq_ignore_ascii_case("dow") {
            Ok(ExtractPart::Dow)
        } else if p.eq_ignore_ascii_case("isodow") {
            Ok(ExtractPart::IsoDow)
        } else if p.eq_ignore_ascii_case("doy") {
            Ok(ExtractPart::Doy)
        } else if p.eq_ignore_ascii_case("week") || p.eq_ignore_ascii_case("weeks") {
            Ok(ExtractPart::Week)
        } else if p.eq_ignore_ascii_case("isoyear") {
            Ok(ExtractPart::IsoYear)
        } else if p.eq_ignore_ascii_case("quarter") || p.eq_ignore_ascii_case("quarters") {
            Ok(ExtractPart::Quarter)
        } else if p.eq_ignore_ascii_case("millisecond") || p.eq_ignore_ascii_case("milliseconds") {
            Ok(ExtractPart::Milliseconds)
        } else if p.eq_ignore_ascii_case("microsecond") || p.eq_ignore_ascii_case("microseconds") {
            Ok(ExtractPart::Microseconds)
        } else if p.eq_ignore_ascii_case("decade") || p.eq_ignore_ascii_case("decades") {
            Ok(ExtractPart::Decade)
        } else if p.eq_ignore_ascii_case("century") || p.eq_ignore_ascii_case("centuries") {
            Ok(ExtractPart::Century)
        } else if p.eq_ignore_ascii_case("millennium") || p.eq_ignore_ascii_case("millennia") {
            Ok(ExtractPart::Millennium)
        } else {
            let other = p.to_ascii_lowercase();
            Err(format!(
                "extract part {other:?} (supported: year, month, day, hour, minute, second, \
                 dow, isodow, doy, week, isoyear, quarter, decade, century, millennium, \
                 julian, epoch, milliseconds, microseconds)"
            ))
        }
    }

    /// The extracted component for `ns` (UTC). Time-of-day parts use
    /// arithmetic on the within-day remainder, identical to `split_ns`
    /// because `split_ns` also takes `rem_euclid(NS_PER_DAY)` first;
    /// calendar parts reuse `split_ns` itself.
    #[inline]
    pub(crate) fn apply(self, ns: i64) -> i64 {
        match self {
            // PG `year` is the *display* year (44 BC → −44).
            ExtractPart::Year => display_year_of(split_ns(ns).0),
            ExtractPart::Month => i64::from(split_ns(ns).1),
            ExtractPart::Day => i64::from(split_ns(ns).2),
            ExtractPart::Hour | ExtractPart::Minute | ExtractPart::Second => {
                let rem = ns.rem_euclid(NS_PER_DAY);
                match self {
                    ExtractPart::Hour => rem / (3600 * NS_PER_SECOND),
                    ExtractPart::Minute => (rem % (3600 * NS_PER_SECOND)) / (60 * NS_PER_SECOND),
                    ExtractPart::Second => (rem % (60 * NS_PER_SECOND)) / NS_PER_SECOND,
                    _ => unreachable!(),
                }
            }
            // Calendar fields use the same day count as `split_ns`;
            // epoch day 0 (1970-01-01) was a Thursday (dow 4 / isodow 4).
            ExtractPart::Dow => (ns.div_euclid(NS_PER_DAY) + 4).rem_euclid(7),
            ExtractPart::IsoDow => (ns.div_euclid(NS_PER_DAY) + 3).rem_euclid(7) + 1,
            ExtractPart::Doy => {
                let days = ns.div_euclid(NS_PER_DAY);
                days - days_from_civil(civil_from_days(days).0, 1, 1) + 1
            }
            ExtractPart::Week | ExtractPart::IsoYear => {
                let days = ns.div_euclid(NS_PER_DAY);
                // ISO year = calendar year of the Thursday in this week.
                let dow_mon = (days + 3).rem_euclid(7);
                let thursday = days + 3 - dow_mon;
                let iso_year = civil_from_days(thursday).0;
                if self == ExtractPart::IsoYear {
                    display_year_of(iso_year)
                } else {
                    // ISO week from day-of-year and ISO weekday:
                    // (doy - isodow + 10) / 7.  Dec 28 is always in the
                    // last ISO week, so it supplies 52/53 for the
                    // previous-year boundary case.
                    let week_of = |day: i64| -> i64 {
                        let yr = civil_from_days(day).0;
                        let doy = day - days_from_civil(yr, 1, 1) + 1;
                        let isodow = (day + 3).rem_euclid(7) + 1;
                        (doy - isodow + 10) / 7
                    };
                    let year = civil_from_days(days).0;
                    if iso_year < year {
                        week_of(days_from_civil(iso_year, 12, 28))
                    } else if iso_year > year {
                        1
                    } else {
                        week_of(days)
                    }
                }
            }
            ExtractPart::Quarter => (i64::from(split_ns(ns).1) - 1) / 3 + 1,
            ExtractPart::Milliseconds => ns.rem_euclid(60 * NS_PER_SECOND) / 1_000_000,
            ExtractPart::Microseconds => ns.rem_euclid(60 * NS_PER_SECOND) / 1_000,
            // floor division on the astronomical year:
            // 1 BC (astro 0) → 0, 9 BC (astro −8) → −1, 44 BC → −5.
            ExtractPart::Decade => split_ns(ns).0.div_euclid(10),
            ExtractPart::Century => century_of(split_ns(ns).0),
            ExtractPart::Millennium => millennium_of(split_ns(ns).0),
        }
    }

    /// Like [`apply`](Self::apply) for a `TIME` value: the distinct
    /// parsed `24:00:00` (ns = one day) extracts hour 24, as in PG,
    /// instead of wrapping to hour 0.
    #[inline]
    pub(crate) fn apply_time(self, ns: i64) -> i64 {
        if ns == NS_PER_DAY && self == ExtractPart::Hour {
            24
        } else {
            self.apply(ns)
        }
    }
}

/// `extract(part FROM ts)` for year/month/day/hour/minute/second (UTC).
pub(crate) fn extract_part_ns(part: &str, ns: i64) -> Result<i64> {
    let part = ExtractPart::parse(part).map_err(Error::Unsupported)?;
    Ok(part.apply(ns))
}

/// Reject temporal casts PostgreSQL does not define (`pg_cast`, oracle
/// 18.7). Casts to `text` (I/O) and everything not involving a temporal
/// source are outside this matrix and stay permitted. An illegal cast
/// is `cannot_coerce` (42846) in PostgreSQL.
pub(crate) fn validate_temporal_cast(from: SqlType, to: SqlType) -> Result<()> {
    let temporal = |t: SqlType| {
        matches!(
            t,
            SqlType::Date
                | SqlType::Time
                | SqlType::Timestamp
                | SqlType::TimestampTz
                | SqlType::Interval
        )
    };
    if !temporal(from) || to == SqlType::Text || to == SqlType::Null || from == SqlType::Null {
        return Ok(());
    }
    let allowed = match from {
        SqlType::Date => matches!(
            to,
            SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date
        ),
        SqlType::Time => matches!(to, SqlType::Interval | SqlType::Time),
        SqlType::Timestamp => matches!(
            to,
            SqlType::Date | SqlType::Time | SqlType::TimestampTz | SqlType::Timestamp
        ),
        SqlType::TimestampTz => matches!(
            to,
            SqlType::Date | SqlType::Time | SqlType::Timestamp | SqlType::TimestampTz
        ),
        SqlType::Interval => matches!(to, SqlType::Time | SqlType::Interval),
        _ => true,
    };
    if allowed {
        Ok(())
    } else {
        Err(Error::TypeError(format!(
            "cannot cast type {} to {}",
            pg_temporal_type_name(from),
            pg_temporal_type_name(to)
        )))
    }
}

/// The PostgreSQL display name of the source type in an `extract`
/// "unit not supported for type" error (oracle 18.7).
pub(crate) fn pg_temporal_type_name(ty: SqlType) -> &'static str {
    match ty {
        SqlType::Timestamp => "timestamp without time zone",
        SqlType::TimestampTz => "timestamp with time zone",
        SqlType::Date => "date",
        SqlType::Time => "time without time zone",
        SqlType::Interval => "interval",
        _ => "unknown",
    }
}

/// Validate an `extract`/`date_part` field against its source type using
/// PostgreSQL 18's full field×type matrix (oracle-verified on PG 18.7).
///
/// * timestamp / timestamptz: every calendar and time field; `timezone*`
///   only on timestamptz.
/// * date: calendar fields + `epoch` + `julian`, never clock fields or
///   `timezone*`.
/// * time: only clock fields (`hour`…`microsecond`) + `epoch`.
/// * interval: symbolic date/time fields + `epoch` + `week` (which PG
///   defines as 0), but no `doy`/`dow`/`isodow`/`isoyear`/`julian`/`timezone*`.
///
/// An unsupported combination is a `feature_not_supported` (0A000) in
/// PostgreSQL; the engine's `Error::Unsupported` maps to that SQLSTATE.
pub(crate) fn validate_extract_unit(field: &str, ty: SqlType, date_part: bool) -> Result<()> {
    let f = field.trim().to_ascii_lowercase();
    let time_field = matches!(
        f.as_str(),
        "hour"
            | "hours"
            | "minute"
            | "minutes"
            | "second"
            | "seconds"
            | "millisecond"
            | "milliseconds"
            | "microsecond"
            | "microseconds"
    );
    let tz_field = matches!(
        f.as_str(),
        "timezone" | "timezone_hour" | "timezone_hours" | "timezone_minute" | "timezone_minutes"
    );
    let calendar_field = matches!(
        f.as_str(),
        "year"
            | "years"
            | "month"
            | "months"
            | "day"
            | "days"
            | "quarter"
            | "quarters"
            | "week"
            | "weeks"
            | "doy"
            | "dow"
            | "isodow"
            | "isoyear"
            | "decade"
            | "decades"
            | "century"
            | "centuries"
            | "millennium"
            | "millennia"
    );
    // Only validate *recognised* PostgreSQL temporal fields. A completely
    // unknown field (e.g. "fortnight") is rejected downstream by the
    // existing `extract part` path, whose error text existing tests rely
    // on; is about fields PG recognises but disallows for a type.
    let known = time_field || tz_field || calendar_field || f == "julian" || f == "epoch";
    if !known {
        return Ok(());
    }
    let ok = match ty {
        SqlType::TimestampTz => {
            time_field || tz_field || calendar_field || f == "julian" || f == "epoch"
        }
        SqlType::Timestamp => time_field || calendar_field || f == "julian" || f == "epoch",
        // `date_part(text, date)` is more permissive than
        // `extract(field FROM date)`: PG returns 0 for clock fields on a
        // DATE through the function form (oracle 18.7), while EXTRACT
        // rejects them with 0A000.
        SqlType::Date => {
            calendar_field || f == "julian" || f == "epoch" || (date_part && time_field)
        }
        SqlType::Time => time_field || f == "epoch",
        SqlType::Interval => time_field || calendar_field || f == "epoch",
        _ => false,
    };
    // Interval rejects the purely-calendar day-of-year/weekday fields and
    // `julian`/`timezone*` even though it accepts year/month/day/quarter.
    let ok = ok
        && !(ty == SqlType::Interval
            && matches!(
                f.as_str(),
                "doy"
                    | "dow"
                    | "isodow"
                    | "isoyear"
                    | "julian"
                    | "timezone"
                    | "timezone_hour"
                    | "timezone_hours"
                    | "timezone_minute"
                    | "timezone_minutes"
            ));
    if ok {
        Ok(())
    } else {
        Err(Error::Unsupported(format!(
            "unit {:?} not supported for type {}",
            field.trim(),
            pg_temporal_type_name(ty)
        )))
    }
}

/// Current time as ns since the Unix epoch.
pub(crate) fn now_ns() -> i64 {
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_nanos()).unwrap_or(i64::MAX),
        Err(_) => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn date_helpers_match_independent_calendar_arithmetic() {
        // Python reference: date(2024,1,1) + timedelta(days=5) == 2024-01-06;
        // (date(2024,3,1) - date(2024,2,28)).days == 2.
        let d = parse_date_ns("2024-01-01").expect("date");
        assert_eq!(format_date_ns(d), "2024-01-01");
        assert_eq!(
            format_date_ns(date_add_days(d, 5).expect("+5")),
            "2024-01-06"
        );
        assert_eq!(
            format_date_ns(date_add_days(d, -1).expect("-1")),
            "2023-12-31"
        );
        assert_eq!(
            date_diff_days(
                parse_date_ns("2024-03-01").expect("d1"),
                parse_date_ns("2024-02-28").expect("d2")
            )
            .expect("diff"),
            2
        );
        // A timestamp cast to date drops the time of day, keeping the day.
        assert_eq!(
            format_date_ns(start_of_day_ns(
                parse_timestamp_ns("2024-01-10 23:59:59").expect("ts")
            )),
            "2024-01-10"
        );
        // Binary date: 4-byte signed days since 2000-01-01 (day 0).
        assert_eq!(
            date_to_pg_days(parse_date_ns("2000-01-01").expect("epoch")),
            0
        );
        assert_eq!(date_to_pg_days(d), 8_766);
        assert_eq!(
            format_date_ns(pg_days_to_date_ns(8_766).expect("decode")),
            "2024-01-01"
        );
        assert!(pg_days_to_date_ns(i32::MAX).is_err());
        // Out-of-range day arithmetic is refused, never silently wrapped.
        assert!(date_add_days(i64::MAX - 1, 1).is_err());
    }

    #[test]
    fn timestamp_parse_format_round_trip() {
        let ns = parse_timestamp_ns("2026-12-11").expect("date only");
        assert_eq!(format_timestamp_ns(ns), "2026-12-11 00:00:00");
        let ns2 = parse_timestamp_ns("2026-12-11T10:20:30.123456").expect("with T");
        assert_eq!(format_timestamp_ns(ns2), "2026-12-11 10:20:30.123456");
        assert_eq!(
            ns2 - ns,
            (10 * 3600 + 20 * 60 + 30) * NS_PER_SECOND + 123_456_000
        );
        let ns3 = parse_timestamp_ns("2026-12-11 10:20:30.5Z").expect("space + Z");
        assert_eq!(format_timestamp_ns(ns3), "2026-12-11 10:20:30.5");
        let off = parse_timestamp_ns("2026-12-11T12:00:00+02:00").expect("offset");
        assert_eq!(format_timestamp_ns(off), "2026-12-11 10:00:00");
        let off2 = parse_timestamp_ns("2026-12-11T05:00:00-0500").expect("offset2");
        assert_eq!(format_timestamp_ns(off2), "2026-12-11 10:00:00");
        assert!(parse_timestamp_ns("2026-12-11T10:00:00+25:00").is_err());
        assert!(parse_timestamp_ns("2026-13-01").is_err());
        assert!(parse_timestamp_ns("2026-02-30").is_err());
        assert!(parse_timestamp_ns("nonsense").is_err());
        assert!(parse_timestamp_ns("2026-12-11 25:00:00").is_err());
        // Pre-epoch timestamps round-trip through euclid division.
        let neg = parse_timestamp_ns("1969-12-31 23:59:59").expect("pre epoch");
        assert_eq!(neg, -NS_PER_SECOND);
        assert_eq!(format_timestamp_ns(neg), "1969-12-31 23:59:59");
        assert_eq!(
            date_of_timestamp_ns(ns2).expect("date"),
            Date::new(2026, 12, 11).expect("date")
        );
        assert_eq!(start_of_day_ns(ns2), ns);
    }

    #[test]
    fn timestamp_out_of_range_rejected_not_saturated() {
        // Years far outside the i64-ns range must error (the old
        // saturating arithmetic stored year 9999 as 2262 and year
        // 1677 as the NULL sentinel instead).
        assert!(parse_timestamp_ns("9999-01-01 00:00:00").is_err());
        assert!(parse_timestamp_ns("1677-01-01 00:00:00").is_err());
        assert!(parse_timestamp_ns("9999-01-01").is_err());
        // The exact representable bounds: i64::MAX and i64::MIN + 1.
        assert_eq!(
            parse_timestamp_ns("2262-04-11 23:47:16.854775807").expect("max ns"),
            i64::MAX
        );
        assert_eq!(
            parse_timestamp_ns("1677-09-21 00:12:43.145224193").expect("min ns + 1"),
            i64::MIN + 1
        );
        // One nanosecond past either end (the low end is the NULL
        // sentinel itself).
        assert!(parse_timestamp_ns("2262-04-11 23:47:16.854775808").is_err());
        assert!(parse_timestamp_ns("1677-09-21 00:12:43.145224192").is_err());
        // A timezone offset that brings the instant back into range
        // is accepted (range check applies to the UTC instant).
        assert!(parse_timestamp_ns("2262-04-12 01:47:16.854775807+02:00").is_ok());
        assert!(parse_timestamp_ns("1677-01-01 00:00:00+00:00").is_err());
    }

    #[test]
    fn float_to_i64_round_pg_semantics() {
        // Round half to even (PG `rint`), not truncation.
        assert_eq!(float_to_i64_round(1.9).expect("1.9"), 2);
        assert_eq!(float_to_i64_round(-1.9).expect("-1.9"), -2);
        assert_eq!(float_to_i64_round(2.5).expect("2.5"), 2);
        assert_eq!(float_to_i64_round(3.5).expect("3.5"), 4);
        assert_eq!(float_to_i64_round(-2.5).expect("-2.5"), -2);
        assert_eq!(float_to_i64_round(0.5).expect("0.5"), 0);
        assert_eq!(float_to_i64_round(-0.5).expect("-0.5"), 0);
        assert_eq!(float_to_i64_round(1.4).expect("1.4"), 1);
        // Range edges: the largest f64 below 2^63 rounds to itself
        // and fits; 2^63 itself does not.
        assert_eq!(
            float_to_i64_round(9_223_372_036_854_775_000.0).expect("in range"),
            i64::MAX - 1023
        );
        assert_eq!(
            float_to_i64_round(-9_223_372_036_854_775_808.0).expect("min"),
            i64::MIN
        );
        assert!(float_to_i64_round(9_223_372_036_854_775_808.0).is_err());
        assert!(float_to_i64_round(1e30).is_err());
        assert!(float_to_i64_round(-1e30).is_err());
        // Non-finite values are errors (PG: integer out of range).
        assert!(float_to_i64_round(f64::NAN).is_err());
        assert!(float_to_i64_round(f64::INFINITY).is_err());
        assert!(float_to_i64_round(f64::NEG_INFINITY).is_err());
    }

    #[test]
    fn date_trunc_and_extract_parts() {
        let ns = parse_timestamp_ns("2026-12-11 10:20:30.123456").expect("ts");
        assert_eq!(
            format_timestamp_ns(date_trunc_ns("day", ns).expect("day")),
            "2026-12-11 00:00:00"
        );
        assert_eq!(
            format_timestamp_ns(date_trunc_ns("hour", ns).expect("hour")),
            "2026-12-11 10:00:00"
        );
        assert_eq!(
            format_timestamp_ns(date_trunc_ns("minute", ns).expect("minute")),
            "2026-12-11 10:20:00"
        );
        assert_eq!(
            format_timestamp_ns(date_trunc_ns("second", ns).expect("second")),
            "2026-12-11 10:20:30"
        );
        // Calendar units (PostgreSQL semantics; 2026-12-11 is a
        // Friday, so its ISO week starts Monday 2026-12-07).
        assert_eq!(
            format_timestamp_ns(date_trunc_ns("week", ns).expect("week")),
            "2026-12-07 00:00:00"
        );
        assert_eq!(
            format_timestamp_ns(date_trunc_ns("month", ns).expect("month")),
            "2026-12-01 00:00:00"
        );
        assert_eq!(
            format_timestamp_ns(date_trunc_ns("quarter", ns).expect("quarter")),
            "2026-10-01 00:00:00"
        );
        assert_eq!(
            format_timestamp_ns(date_trunc_ns("year", ns).expect("year")),
            "2026-01-01 00:00:00"
        );
        // Leap day, month end, ISO-week Sunday, and pre-epoch cases
        // (hand-computed):
        // (input, unit, expected) — 2024-02-29 Thu (leap year),
        // 2026-01-04 Sun (week starts 2025-12-29), 1969-12-31 Wed
        // (pre-epoch), 1960-02-29 Mon (pre-epoch leap day),
        // 1970-01-01 Thu (epoch; week starts 1969-12-29).
        let cases: &[(&str, &str, &str)] = &[
            ("2024-02-29 15:04:05", "week", "2024-02-26 00:00:00"),
            ("2024-02-29 15:04:05", "month", "2024-02-01 00:00:00"),
            ("2024-02-29 15:04:05", "quarter", "2024-01-01 00:00:00"),
            ("2024-02-29 15:04:05", "year", "2024-01-01 00:00:00"),
            ("2026-01-04 23:59:59", "week", "2025-12-29 00:00:00"),
            ("2026-01-31 12:00:00", "week", "2026-01-26 00:00:00"),
            ("1969-12-31 23:59:59", "week", "1969-12-29 00:00:00"),
            ("1969-12-31 23:59:59", "month", "1969-12-01 00:00:00"),
            ("1969-12-31 23:59:59", "quarter", "1969-10-01 00:00:00"),
            ("1969-12-31 23:59:59", "year", "1969-01-01 00:00:00"),
            ("1960-02-29 00:00:00", "week", "1960-02-29 00:00:00"),
            ("1960-02-29 00:00:00", "month", "1960-02-01 00:00:00"),
            ("1970-01-01 00:00:00", "week", "1969-12-29 00:00:00"),
            ("1970-01-01 00:00:00", "month", "1970-01-01 00:00:00"),
            ("2026-12-11 10:20:30", "weeks", "2026-12-07 00:00:00"),
            ("2026-12-11 10:20:30", "quarters", "2026-10-01 00:00:00"),
        ];
        for (input, unit, expected) in cases {
            let v = parse_timestamp_ns(input).expect("ts");
            assert_eq!(
                format_timestamp_ns(date_trunc_ns(unit, v).expect("trunc")),
                *expected,
                "date_trunc({unit:?}, {input:?})"
            );
        }
        // decade/century/millennium and sub-second units (2026-12-11 in `ns`).
        assert_eq!(
            format_timestamp_ns(date_trunc_ns("decade", ns).expect("decade")),
            "2020-01-01 00:00:00"
        );
        assert_eq!(
            format_timestamp_ns(date_trunc_ns("century", ns).expect("century")),
            "2001-01-01 00:00:00"
        );
        assert_eq!(
            format_timestamp_ns(date_trunc_ns("millennium", ns).expect("millennium")),
            "2001-01-01 00:00:00"
        );
        assert!(date_trunc_ns("fortnight", ns).is_err());
        assert_eq!(extract_part_ns("year", ns).expect("year"), 2026);
        assert_eq!(extract_part_ns("month", ns).expect("month"), 12);
        assert_eq!(extract_part_ns("day", ns).expect("day"), 11);
        assert_eq!(extract_part_ns("hour", ns).expect("hour"), 10);
        assert_eq!(extract_part_ns("minute", ns).expect("minute"), 20);
        assert_eq!(extract_part_ns("second", ns).expect("second"), 30);
        // Quarter, ISO week/date fields and day-of-week were added by the
        // scalar-functions work; the old "unsupported" expectation is gone.
        assert_eq!(extract_part_ns("quarter", ns).expect("quarter"), 4);
        assert_eq!(extract_part_ns("dow", ns).expect("dow"), 5);
        assert_eq!(extract_part_ns("week", ns).expect("week"), 50);
    }

    #[test]
    fn date_trunc_out_of_range_is_error_not_sentinel() {
        // Truncations whose result predates the representable range
        // (millennium of 1999 is 1001-01-01, century of 1678 is
        // 1601-01-01, decade of 1677 is 1670-01-01) must be a clear
        // out-of-range error, like make_timestamp and literal
        // parsing -- never i64::MIN (the NULL sentinel, which used
        // to render as SQL NULL) and never a wrapped value.
        let mut checked = 0u64;
        for (input, unit) in [
            ("1999-06-15 12:00:00", "millennium"),
            ("2000-06-15 12:00:00", "millennium"),
            ("1800-06-15 12:00:00", "millennium"),
            ("1678-06-15 12:00:00", "century"),
            ("1677-10-15 12:00:00", "decade"),
            ("1677-12-15 12:00:00", "year"),
            ("1677-09-21 00:12:43.145224193", "microsecond"),
            ("1677-09-21 00:12:43.145224193", "second"),
            ("1677-09-21 00:12:43.145224193", "day"),
            ("1677-09-21 00:12:43.145224193", "month"),
        ] {
            let ns = parse_timestamp_ns(input).expect("ts");
            let err = date_trunc_ns(unit, ns).expect_err("out of range");
            let msg = format!("{err:?}");
            assert!(
                msg.contains("timestamp out of range"),
                "{unit} of {input}: {msg}"
            );
            checked += 1;
        }
        // Representable truncations near the edges stay exact.
        for (input, unit, expected) in [
            ("1999-06-15 12:00:00", "century", "1901-01-01 00:00:00"),
            ("1999-06-15 12:00:00", "decade", "1990-01-01 00:00:00"),
            ("2001-06-15 12:00:00", "millennium", "2001-01-01 00:00:00"),
            ("1678-01-01 00:00:00", "year", "1678-01-01 00:00:00"),
            (
                "2262-04-11 23:47:16.854775807",
                "year",
                "2262-01-01 00:00:00",
            ),
            (
                "2262-04-11 23:47:16.854775807",
                "second",
                "2262-04-11 23:47:16",
            ),
            ("1677-10-01 12:34:56.123456", "month", "1677-10-01 00:00:00"),
        ] {
            let ns = parse_timestamp_ns(input).expect("ts");
            assert_eq!(
                format_timestamp_ns(date_trunc_ns(unit, ns).expect("trunc")),
                expected,
                "date_trunc({unit:?}, {input:?})"
            );
            checked += 1;
        }
        assert!(checked >= 16, "checked={checked}");
    }

    #[test]
    fn parse_lowercase_t_and_z_separators() {
        let utc = crate::sql::tz::Zone::utc();
        let plain = parse_timestamp_ns("2024-03-10 12:00:00").expect("plain");
        // Every lowercase combination reads exactly like its
        // uppercase counterpart, in the plain parser, both fast
        // paths, the timestamptz classifier and the attached-offset
        // classifier.
        for text in [
            "2024-03-10t12:00:00",
            "2024-03-10t12:00:00z",
            "2024-03-10t12:00:00Z",
            "2024-03-10T12:00:00z",
            "2024-03-10 12:00:00z",
            "2024-03-10t12:00:00.123456z",
        ] {
            let want = if text.contains(".123456") {
                plain + 123_456_000
            } else {
                plain
            };
            assert_eq!(parse_timestamp_ns(text).expect(text), want, "{text:?}");
            assert_eq!(
                parse_timestamptz_ns(text, utc.clone()).expect(text),
                want,
                "{text:?} timestamptz"
            );
            assert!(
                text_has_zone_offset(text) || !text.ends_with(['z', 'Z']),
                "{text:?}"
            );
        }
        // Lowercase separator with a numeric offset (attached and
        // spaced) and with a named zone token.
        let off = parse_timestamp_ns("2024-03-10 12:00:00+05:30").expect("off");
        assert_eq!(
            parse_timestamptz_ns("2024-03-10t12:00:00+05:30", utc.clone()).expect("t+off"),
            off
        );
        assert_eq!(
            parse_timestamptz_ns("2024-03-10t12:00:00 +05:30", utc.clone()).expect("t spaced off"),
            off
        );
        assert!(parse_timestamptz_fast("2024-03-10t12:00:00+05:30", &utc).is_some());
        assert!(parse_timestamptz_fast("2024-03-10t12:00:00z", &utc).is_some());
        assert_eq!(parse_timestamp_fast("2024-03-10t12:00:00"), Some(plain));
        // `++` offset forms stay refused in every separator case.
        for text in [
            "2024-03-10t12:00:00++05:30",
            "2024-03-10T12:00:00++05:30",
            "2024-03-10t12:00:00+05:30Z",
            "2024-03-10++05:30",
        ] {
            assert!(
                parse_timestamptz_ns(text, utc.clone()).is_err(),
                "{text:?} must be refused"
            );
        }
        // A spaced `Z`/`z` after a numeric offset is malformed in
        // every separator and offset spelling (PostgreSQL 22007):
        // the spaced-token route must refuse it exactly like the
        // attached `+05:30Z` form above, in the timestamptz parser
        // and the plain parser alike. A spaced `Z` after a
        // sign-less time stays accepted with the plain reading.
        for text in [
            "2024-03-10t12:00:00+05:30 Z",
            "2024-03-10t12:00:00+05:30 z",
            "2024-03-10T12:00:00+05:30 Z",
            "2024-03-10 12:00:00+05:30 Z",
            "2024-03-10t12:00:00+0530 Z",
            "2024-03-10t12:00:00-08 z",
            "2024-03-10t12:00:00+05 Z",
            "2024-03-10t12:00:00+05:30  Z",
            "2024-03-10t12:00:00+05:30\tZ",
            "2024-03-10t12:00:00.123456+05:30 Z",
        ] {
            assert!(
                parse_timestamptz_ns(text, utc.clone()).is_err(),
                "{text:?} must be refused (timestamptz)"
            );
            assert!(
                parse_timestamp_ns(text).is_err(),
                "{text:?} must be refused (timestamp)"
            );
        }
        for text in [
            "2024-03-10t12:00:00 Z",
            "2024-03-10T12:00:00 z",
            "2024-03-10 12:00:00 Z",
        ] {
            assert_eq!(
                parse_timestamptz_ns(text, utc.clone()).expect(text),
                plain,
                "{text:?} spaced Z keeps the plain reading"
            );
        }
        // A date-only string glued to an offset still goes through
        // the date-attached route, and a lowercase `t` never makes
        // that route swallow a datetime.
        assert!(parse_date_attached_offset_ns("2024-03-10t12:00:00+05:30").is_none());
        assert!(parse_date_attached_offset_ns("2024-03-10+05:30").is_some());
        // TIME input rejects a `t` separator in PostgreSQL; the
        // lowercase extension above is for timestamps only, and
        // this parser keeps its pre-existing uppercase-`T` reading.
        assert!(parse_time_ns("2024-03-10t12:00:00").is_err());
        // Hour 24 and second 60 carry, in every separator case.
        let next = parse_timestamp_ns("2024-03-11 00:00:00").expect("next");
        for text in [
            "2024-03-10t24:00:00z",
            "2024-03-10 23:59:60",
            "2024-03-10T23:59:60Z",
        ] {
            assert_eq!(parse_timestamp_ns(text).expect(text), next, "{text:?}");
        }
        // A sub-microsecond tail on 24:00:00 rounds to zero at
        // PostgreSQL's microsecond precision (the stored ns value
        // keeps the digits, as everywhere in this engine).
        assert_eq!(
            format_timestamp_ns(
                parse_timestamp_ns("2024-03-10 24:00:00.0000001").expect("24:00:00.1us")
            ),
            "2024-03-11 00:00:00"
        );
        assert_eq!(
            parse_timestamptz_ns("2024-03-10t24:00:00+05:30", utc.clone()).expect("24 off"),
            next - 5 * 3600 * NS_PER_SECOND - 1800 * NS_PER_SECOND
        );
        for text in [
            "2024-03-10 24:00:01",
            "2024-03-10 24:01:00",
            "2024-03-10 24:00:00.000001",
        ] {
            assert!(
                parse_timestamp_ns(text).is_err(),
                "{text:?} must be refused"
            );
        }
    }

    #[test]
    fn symbol_column_watermark_and_equality() {
        let snap = SymSnapshot::from_list(vec!["AAA".to_string(), "BBB".to_string()]);
        // id 2 is at/beyond the watermark (interned after the
        // snapshot): it must resolve as NULL, exactly as the old
        // owned-text materialisation produced NULL for it.
        let col = ResultColumn::from_symbol_ids(
            vec![Some(0), Some(1), None, Some(2), Some(u32::MAX)],
            &snap,
        );
        assert_eq!(col.len(), 5);
        assert_eq!(col.text_at(0), Some("AAA"));
        assert_eq!(col.text_at(1), Some("BBB"));
        assert_eq!(col.text_at(2), None);
        assert_eq!(col.text_at(3), None, "out-of-snapshot id resolves NULL");
        assert_eq!(col.text_at(4), None);
        assert_eq!(column_value(&col, 0), Value::Text("AAA".to_string()));
        assert_eq!(column_value(&col, 3), Value::Null);

        // Cross-representation equality: Symbol == Text with the same
        // resolved texts (out-of-snapshot id == NULL text cell).
        let text_col = ResultColumn::Text(vec![
            Some("AAA".to_string()),
            Some("BBB".to_string()),
            None,
            None,
            None,
        ]);
        assert_eq!(col, text_col);
        assert_eq!(text_col, col);
        //...and a differing text breaks equality.
        let other_text = ResultColumn::Text(vec![
            Some("AAA".to_string()),
            Some("CCC".to_string()),
            None,
            None,
            None,
        ]);
        assert_ne!(col, other_text);

        // Symbol == Symbol over a different arena with same texts.
        let snap2 = SymSnapshot::from_list(vec!["AAA".to_string(), "BBB".to_string()]);
        let col2 = ResultColumn::from_symbol_ids(
            vec![Some(0), Some(1), None, Some(2), Some(u32::MAX)],
            &snap2,
        );
        assert_eq!(col, col2);
        let col3 = ResultColumn::from_symbol_ids(vec![Some(1)], &snap2);
        let col4 = ResultColumn::from_symbol_ids(vec![Some(0)], &snap2);
        assert_ne!(col3, col4);
    }

    #[test]
    fn from_symbol_ids_materialises_overlay_snapshot_to_text() {
        // Overlay snapshots (virtual-catalog queries) must never
        // produce Symbol columns: overlay ids do not exist in the
        // database arena a Symbol column carries.
        let base = SymSnapshot::from_list(vec!["AAA".to_string()]);
        let overlay = std::sync::Arc::new(crate::symbol::SharedSymbols::from_list(&[
            "pg_catalog".to_string()
        ]));
        let merged = SymSnapshot::merged(base.shared_arena(), base.len(), overlay);
        assert!(merged.has_overlay());
        assert_eq!(merged.resolve("AAA"), Some(0), "database id wins");
        assert_eq!(
            merged.resolve("pg_catalog"),
            Some(1),
            "overlay above watermark"
        );
        let col = ResultColumn::from_symbol_ids(vec![Some(0), Some(1), None, Some(2)], &merged);
        assert!(
            matches!(col, ResultColumn::Text(_)),
            "overlay column materialises"
        );
        assert_eq!(col.text_at(0), Some("AAA"));
        assert_eq!(col.text_at(1), Some("pg_catalog"));
        assert_eq!(col.text_at(2), None);
        assert_eq!(col.text_at(3), None, "out-of-snapshot id resolves NULL");
        assert_eq!(
            col,
            ResultColumn::Text(vec![
                Some("AAA".to_string()),
                Some("pg_catalog".to_string()),
                None,
                None,
            ])
        );
        // The plain (non-overlay) path still carries dictionary ids.
        let plain = ResultColumn::from_symbol_ids(vec![Some(0)], &base);
        assert!(matches!(plain, ResultColumn::Symbol { .. }));
    }

    /// On a tagged dual snapshot a result with NO tagged
    /// cells stays dictionary-encoded over the live arena (base
    /// watermark), while any tagged cell materialises the whole
    /// column to text with dual-correct rendering.
    #[test]
    fn from_symbol_ids_dual_encoded_until_tagged() {
        let base = SymSnapshot::from_list(vec!["AAA".to_string(), "BBB".to_string()]);
        let overlay = std::sync::Arc::new(crate::symbol::SharedSymbols::from_list(&[
            "STAGED".to_string()
        ]));
        let dual = SymSnapshot::dual_merged(base.shared_arena(), base.len(), overlay);
        assert!(dual.is_dual());
        let tagged = dual
            .resolve("STAGED")
            .expect("overlay-only resolves tagged");
        assert_ne!(tagged, 0);
        // Untagged-only (incl. NULL sentinel passed as Some(MAX) and
        // an out-of-watermark untagged id): stays encoded, renders
        // live texts / NULL exactly like the dual snapshot.
        let col = ResultColumn::from_symbol_ids(
            vec![Some(0), Some(1), None, Some(2), Some(u32::MAX)],
            &dual,
        );
        assert!(
            matches!(col, ResultColumn::Symbol { .. }),
            "untagged-only dual result stays encoded: {col:?}"
        );
        assert_eq!(col.text_at(0), Some("AAA"));
        assert_eq!(col.text_at(1), Some("BBB"));
        assert_eq!(col.text_at(2), None);
        assert_eq!(col.text_at(3), None, "at/above live watermark");
        assert_eq!(col.text_at(4), None, "NULL sentinel");
        // One tagged cell forces the text path, still dual-correct.
        let col = ResultColumn::from_symbol_ids(vec![Some(0), Some(tagged), None], &dual);
        assert!(
            matches!(col, ResultColumn::Text(_)),
            "tagged cell materialises: {col:?}"
        );
        assert_eq!(col.text_at(0), Some("AAA"));
        assert_eq!(col.text_at(1), Some("STAGED"));
        assert_eq!(col.text_at(2), None);
    }

    #[test]
    fn symbol_column_append_value_resolution() {
        let snap = SymSnapshot::from_list(vec!["AAA".to_string(), "BBB".to_string()]);
        let mut col = ResultColumn::from_symbol_ids(Vec::new(), &snap);
        col.append_value(Value::Text("BBB".to_string()))
            .expect("in-snapshot text resolves");
        col.append_value(Value::Null).expect("null appends");
        assert_eq!(col.text_at(0), Some("BBB"));
        assert_eq!(col.text_at(1), None);
        // Failure case: text outside the snapshot cannot be stored.
        assert!(col.append_value(Value::Text("ZZZ".to_string())).is_err());
        assert!(col.append_value(Value::Long(1)).is_err());
        // Failed appends must not have pushed a cell.
        assert_eq!(col.len(), 2);
    }

    #[test]
    fn value_text_rendering() {
        assert_eq!(Value::Bool(true).to_text(), Some("t".to_string()));
        assert_eq!(Value::Bool(false).to_text(), Some("f".to_string()));
        assert_eq!(Value::Null.to_text(), None);
        // Computed NaN is a genuine float value (PG), not NULL.
        assert_eq!(Value::Float(f64::NAN).to_text(), Some("NaN".to_string()));
        assert_eq!(
            Value::Float(f64::INFINITY).to_text(),
            Some("Infinity".to_string())
        );
        assert_eq!(Value::Float(10.0).to_text(), Some("10".to_string()));
        assert_eq!(Value::Float(1.5).to_text(), Some("1.5".to_string()));
        assert_eq!(Value::Long(-3).to_text(), Some("-3".to_string()));
    }

    /// Independent copy of the old per-row implementation (full
    /// `split_ns` + lowercased string match). The hoisted/arithmetic
    /// path must agree with it bit-for-bit for every part and timestamp.
    fn reference_extract(part: &str, ns: i64) -> Option<i64> {
        let part = part.trim().to_ascii_lowercase();
        let (year, month, day, hour, minute, second, _) = split_ns(ns);
        match part.as_str() {
            "year" | "years" => Some(year),
            "month" | "months" => Some(i64::from(month)),
            "day" | "days" => Some(i64::from(day)),
            "hour" | "hours" => Some(hour),
            "minute" | "minutes" => Some(minute),
            "second" | "seconds" => Some(second),
            _ => None,
        }
    }

    #[test]
    fn extract_part_fast_path_matches_reference_across_parts_and_timestamps() {
        let fields = [
            "year", "years", " YEAR ", "month", "months", " MoNtH\t", "day", "days", " Day ",
            "hour", "hours", " HOUR ", "minute", "minutes", "\tMiNuTe", "second", "seconds",
            " Second ",
        ];
        let times: [i64; 14] = [
            0,
            1,
            NS_PER_SECOND - 1,
            NS_PER_SECOND,
            59 * NS_PER_SECOND,
            60 * NS_PER_SECOND,
            3599 * NS_PER_SECOND,
            3600 * NS_PER_SECOND,
            86399 * NS_PER_SECOND,
            NS_PER_DAY - 1,
            NS_PER_DAY,
            -1,
            -NS_PER_DAY - 1,
            4_102_444_800_000_000_000, // 2100-03-01
        ];
        for field in fields {
            let parsed = ExtractPart::parse(field).expect("valid field");
            for &ns in &times {
                let want = reference_extract(field, ns).expect("reference value");
                assert_eq!(
                    parsed.apply(ns),
                    want,
                    "field={field:?} ns={ns}: hoisted apply vs reference"
                );
                assert_eq!(
                    extract_part_ns(field, ns).expect("wrapper value"),
                    want,
                    "field={field:?} ns={ns}: wrapper vs reference"
                );
            }
        }
    }

    #[test]
    fn extract_part_invalid_field_keeps_legacy_error_message() {
        for field in ["fortnight", "  weeky ", "HOURS2", "\tfoo"] {
            let want_other = field.trim().to_ascii_lowercase();
            let want = format!(
                "extract part {want_other:?} (supported: year, month, day, hour, minute, second, \
                 dow, isodow, doy, week, isoyear, quarter, decade, century, millennium, julian, \
                 epoch, milliseconds, microseconds)"
            );
            match extract_part_ns(field, 0) {
                Err(Error::Unsupported(msg)) => assert_eq!(msg, want),
                other => panic!("expected Unsupported, got {other:?}"),
            }
            assert_eq!(ExtractPart::parse(field).unwrap_err(), want);
        }
    }

    /// the attached-offset fast path must agree with the
    /// spaced-token path and with pristine main's offset-first check
    /// for every explicit-offset shape; offset-less text still reads
    /// in the supplied zone; BC still refuses. A drive-by failure of
    /// any arm here was the shape of the COPY/INSERT
    /// regressions.
    #[test]
    fn parse_timestamptz_attached_offset_paths() {
        let zone = crate::sql::tz::Zone::utc();
        let wall = parse_timestamp_ns("2024-06-15 12:00:00").expect("parse");
        for text in [
            "2024-06-15 12:00:00+00",
            "2024-06-15 12:00:00Z",
            "2024-06-15 12:00:00 +00",
            "2024-06-15 12:00:00 +0000",
            "2024-06-15 12:00:00 +00:00",
        ] {
            assert_eq!(
                parse_timestamptz_ns(text, zone.clone()).expect(text),
                wall,
                "{text}"
            );
        }
        let expect = wall - (5 * 3600 + 1800) * NS_PER_SECOND;
        assert_eq!(
            parse_timestamptz_ns("2024-06-15 12:00:00+05:30", zone.clone()).expect("attached"),
            expect
        );
        assert_eq!(
            parse_timestamptz_ns("2024-06-15 12:00:00 +05:30", zone.clone()).expect("spaced"),
            expect
        );
        let ny = crate::sql::tz::parse_zone("America/New_York").expect("zone");
        assert_eq!(
            parse_timestamptz_ns("2024-06-15 12:00:00", ny).expect("offset-less"),
            wall + 4 * 3600 * NS_PER_SECOND,
            "offset-less June wall reads in EDT"
        );
        assert!(parse_timestamptz_ns("2024-01-01 12:00:00+00 BC", zone.clone()).is_err());
        assert!(parse_timestamptz_ns("2024-01-01 12:00:00 BC", zone).is_err());
    }

    /// A date-only timestamptz text carries no offset designator:
    /// PostgreSQL reads it as midnight in the session zone (oracle
    /// PG 18.7, `SET TIME ZONE x; SELECT 'D'::timestamptz` gives the
    /// midnight wall time with x's offset at that instant). The
    /// offsets below were read off that oracle. Trailing/leading
    /// spaces and single-digit month/day forms read the same way.
    #[test]
    fn parse_timestamptz_date_only_reads_in_session_zone() {
        // (session zone, date, offset seconds east at local midnight)
        let cases: [(&str, &str, i64); 14] = [
            ("America/New_York", "2024-03-10", -5 * 3600),
            ("America/New_York", "2024-11-03", -4 * 3600),
            ("America/New_York", "2024-06-15", -4 * 3600),
            ("Asia/Kolkata", "2024-03-10", 5 * 3600 + 1800),
            ("Asia/Kathmandu", "2024-03-10", 5 * 3600 + 2700),
            ("Europe/London", "2024-03-31", 0),
            ("Europe/London", "2024-04-15", 3600),
            ("Australia/Lord_Howe", "2024-04-07", 11 * 3600),
            ("Australia/Lord_Howe", "2024-10-06", 10 * 3600 + 1800),
            ("Pacific/Chatham", "2024-04-07", 13 * 3600 + 2700),
            ("Pacific/Chatham", "2024-09-29", 12 * 3600 + 2700),
            ("Etc/GMT+5", "2024-03-10", -5 * 3600),
            ("Etc/GMT-8", "2024-03-10", 8 * 3600),
            ("UTC", "2024-03-10", 0),
        ];
        let mut checked = 0u64;
        for &(zname, date, offset_s) in &cases {
            let zone = crate::sql::tz::parse_zone(zname).expect("zone");
            let wall = parse_timestamp_ns(date).expect("date wall");
            let want = wall - offset_s * NS_PER_SECOND;
            assert_eq!(
                i64::from(zone.offset_at(want)),
                offset_s,
                "oracle offset table stale for {zname} {date}"
            );
            let (y, m, d) = (&date[0..4], &date[5..7], &date[8..10]);
            let md = m.trim_start_matches('0');
            let dd = d.trim_start_matches('0');
            for text in [
                date.to_string(),
                format!("{date} "),
                format!("  {date}  "),
                format!("{y}-{md}-{dd}"),
            ] {
                assert_eq!(
                    parse_timestamptz_ns(&text, zone.clone()).expect(&text),
                    want,
                    "{zname} {text:?} must be session-zone midnight"
                );
                checked += 1;
            }
        }
        // Genuine designators on a date-only text still win over the
        // session zone: attached `+` offsets, spaced offsets, `Z`,
        // UTC/GMT names, and spaced named zones (fixed, IANA and
        // POSIX-signed), all as PostgreSQL 18.7 reads them.
        let ny = crate::sql::tz::parse_zone("America/New_York").expect("ny");
        let midnight = parse_timestamp_ns("2024-03-10").expect("wall");
        let h = NS_PER_SECOND;
        for (text, want) in [
            ("2024-03-10+05:30", midnight - (5 * 3600 + 1800) * h),
            ("2024-03-10+05", midnight - 5 * 3600 * h),
            ("2024-03-10+0530", midnight - (5 * 3600 + 1800) * h),
            ("2024-3-1+05:30", {
                let w = parse_timestamp_ns("2024-03-01").expect("wall");
                w - (5 * 3600 + 1800) * h
            }),
            ("2024-03-10 +05:30", midnight - (5 * 3600 + 1800) * h),
            ("2024-03-10Z", midnight),
            ("2024-03-10 UTC", midnight),
            ("2024-03-10 GMT", midnight),
            ("2024-03-10 PST", midnight + 8 * 3600 * h),
            ("2024-03-10 America/New_York", midnight + 5 * 3600 * h),
            // POSIX sign: UTC+3 is UTC-03, Etc/GMT+5 is UTC-05.
            ("2024-03-10 UTC+3", midnight + 3 * 3600 * h),
            ("2024-03-10 Etc/GMT+5", midnight + 5 * 3600 * h),
            ("2024-03-10 12:00:00 UTC+3", {
                let w = parse_timestamp_ns("2024-03-10 12:00:00").expect("wall");
                w + 3 * 3600 * h
            }),
        ] {
            assert_eq!(
                parse_timestamptz_ns(text, ny.clone()).expect(text),
                want,
                "{text:?}"
            );
            checked += 1;
        }
        // A `-` glued to the date is not an offset designator in
        // PostgreSQL (invalid input syntax); keep refusing it, and
        // keep refusing impossible dates and BC.
        for text in [
            "2024-03-10-05:30",
            "2024-02-30",
            "2024-03-10 BC",
            "2024-03-10 12:00:00 <-03>3",
        ] {
            assert!(parse_timestamptz_ns(text, ny.clone()).is_err(), "{text}");
            checked += 1;
        }
        assert!(checked >= 70, "checked={checked}");
    }

    /// Malformed offsets glued onto a date-only text are refused,
    /// as PostgreSQL 18.7 refuses them (22007; `+05+30` is 22009
    /// there — asserted error-only here): a doubled or mixed sign
    /// (`++05:30`, `+-05:30`, `+ +05:30`), a sign or `Z` after the
    /// offset, and trailing junk. Expected results are the
    /// oracle's (`probe_pg_forms.py` on PG 18.7), not this
    /// parser's reference. Genuine attached offsets still read
    /// midnight at the stated offset in every session zone.
    #[test]
    fn parse_timestamptz_malformed_date_attached_offset_rejected() {
        let zones = ["UTC", "America/New_York", "Asia/Kolkata"]
            .map(|z| crate::sql::tz::parse_zone(z).expect("zone"));
        let midnight = parse_timestamp_ns("2024-03-10").expect("wall");
        let h = NS_PER_SECOND;
        let mut checked = 0u64;
        // (malformed text, PG verdict: all refuse)
        for text in [
            "2024-03-10++05:30",
            "2024-03-10++05",
            "2024-03-10++0530",
            "2024-03-10++5:30",
            "2024-03-10+-05:30",
            "2024-03-10+ +05:30",
            "2024-03-10+05:30+",
            "2024-03-10+0530+",
            "2024-03-10+05:30Z",
            "2024-03-10+05:30z",
            "2024-03-10+05:30x",
            "2024-03-10+05:30:00Z",
            "2024-03-10+05:30:00+00",
            "2024-03-10+05+30",
            "2024-03-10-05:30",
        ] {
            assert_eq!(
                parse_date_attached_offset_ns(text),
                None,
                "{text:?} must not qualify as date-attached offset"
            );
            for zone in &zones {
                assert!(
                    parse_timestamptz_ns(text, zone.clone()).is_err(),
                    "{text:?} must be refused"
                );
                checked += 1;
            }
        }
        // Genuine designators: PG accepts these, midnight at the
        // stated offset regardless of session zone.
        for (text, off_s) in [
            ("2024-03-10+05:30", 5 * 3600 + 1800),
            ("2024-03-10+05", 5 * 3600),
            ("2024-03-10+0530", 5 * 3600 + 1800),
            ("2024-03-10+5:30", 5 * 3600 + 1800),
            ("2024-03-10+05:30:00", 5 * 3600 + 1800),
            ("2024-03-10+05:30:30", 5 * 3600 + 1830),
        ] {
            let want = midnight - off_s * h;
            assert_eq!(
                parse_date_attached_offset_ns(text),
                Some(want),
                "{text:?} helper"
            );
            for zone in &zones {
                assert_eq!(
                    parse_timestamptz_ns(text, zone.clone()).expect(text),
                    want,
                    "{text:?}"
                );
                checked += 1;
            }
        }
        // Fast path (datetime shapes): genuine offsets parse;
        // malformed fast shapes are refused by the fast parser
        // itself. (The general wall parser's handling of a
        // doubled sign after a time field is pre-existing main
        // behaviour, out of scope here.)
        let utc = crate::sql::tz::Zone::utc();
        for text in ["2024-03-10 12:00:00+05:30", "2024-03-10T12:00:00+05:30"] {
            assert!(
                parse_timestamptz_fast(text, &utc).is_some(),
                "fast path must take {text:?}"
            );
            checked += 1;
        }
        for text in [
            "2024-03-10 12:00:00++05:30",
            "2024-03-10 12:00:00+05:30+",
            "2024-03-10 12:00:00+05:30Z",
            "2024-03-10T12:00:00++05:30",
        ] {
            assert!(
                parse_timestamptz_fast(text, &utc).is_none(),
                "fast path must refuse {text:?}"
            );
            checked += 1;
        }
        assert!(checked >= 60, "checked={checked}");
    }

    /// the single-pass classifier must be decision-identical
    /// to the two-scan fast path + slow scan on 200k generated
    /// timestamp strings (all shapes) across four zones: same ns
    /// or same error. The reference below is the body verbatim.
    #[test]
    fn parse_timestamptz_fuzz_vs_old() {
        use crate::sql::tz::Zone;
        fn old_parse(text: &str, zone: Zone) -> Result<i64> {
            // Reference semantics are PostgreSQL's, verified against
            // the 18.7 oracle (not the pre-fix branch behaviour):
            // date-attached `+` offsets and alphabetic named-zone
            // tokens go through their dedicated arms below.
            if let Some(ns) = parse_date_attached_offset_ns(text) {
                return Ok(ns);
            }
            let trimmed = text.trim();
            if text_has_zone_offset(trimmed) {
                match trimmed.rfind(|c: char| c.is_whitespace()) {
                    Some(sp) => {
                        let tok = trimmed[sp..].trim_start();
                        if !(tok.starts_with(['+', '-'])
                            || tok.eq_ignore_ascii_case("z")
                            || tok.chars().next().is_some_and(|c| c.is_alphabetic()))
                        {
                            return parse_timestamp_ns(text);
                        }
                    }
                    None => return parse_timestamp_ns(text),
                }
            }
            if let Some(sp) = trimmed.rfind(|c: char| c.is_whitespace()) {
                let (head, tok) = (&trimmed[..sp], trimmed[sp..].trim_start());
                if !head.is_empty() && !tok.is_empty() {
                    if tok.eq_ignore_ascii_case("BC") {
                        return Err(Error::TypeError(format!(
                            "timestamp out of range: {trimmed:?} (supported range is 1677-09-21 00:12:43.145224193 to 2262-04-11 23:47:16.854775807)"
                        )));
                    }
                    if let Some(off_ns) = parse_iso_offset_token_ns(tok) {
                        if let Ok(wall) = parse_timestamp_ns(head) {
                            return Ok(wall.saturating_sub(off_ns));
                        }
                    } else if tok == "Z" || tok == "z" {
                        if let Ok(wall) = parse_timestamp_ns(head) {
                            return Ok(wall);
                        }
                    } else if (tok.as_bytes()[0].is_ascii_alphabetic() || tok.starts_with('<'))
                        && !text_has_zone_offset(head)
                    {
                        if let Ok(wall) = parse_timestamp_ns(head) {
                            let z = crate::sql::tz::parse_zone_explicit(tok)?;
                            return Ok(z.wall_to_utc(wall));
                        }
                    }
                }
            }
            if text_has_zone_offset(text) {
                return parse_timestamp_ns(text);
            }
            let wall = parse_timestamp_ns(text)?;
            Ok(zone.wall_to_utc(wall))
        }
        struct Lcg(u64);
        impl Lcg {
            fn next(&mut self) -> u64 {
                let mut x = self.0;
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                self.0 = x;
                x
            }
            fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
                &xs[(self.next() % xs.len() as u64) as usize]
            }
        }
        let zones = [
            Zone::utc(),
            crate::sql::tz::parse_zone("America/New_York").expect("ny"),
            crate::sql::tz::parse_zone("Asia/Kathmandu").expect("ktm"),
            crate::sql::tz::parse_zone("+05:30").expect("pos"),
        ];
        let years = [
            0i64, 1, 999, 1677, 1678, 1900, 1969, 1999, 2023, 2024, 2025, 2262, 2263, 9999,
        ];
        let offs = [
            "+00",
            "-05:30",
            "+05:30",
            "Z",
            "z",
            "+0000",
            "-0500",
            "+14:00",
            "-12",
            "+5",
            "",
            "+25:00",
            "+24:00",
            "+23:60",
            "+00:00:60",
            "+00:00:00",
            "+23:59:59",
            "-00:30",
            "+000",
            "+00:",
            "+:00",
        ];
        let toks = [
            "UTC",
            "PST",
            "EST",
            "GMT",
            "America/New_York",
            "Asia/Tokyo",
            "UTC+3",
            "<-03>3",
            "XYZ",
            "BC",
            "AD",
            "UTC-3",
        ];
        let garbage = "0123456789-:TZz+/. abcXYZ<>PSTBC\t";
        let gchars: Vec<char> = garbage.chars().collect();
        let mut lcg = Lcg(0x9E37_79B9_7F4A_7C15);
        let mut cases = 0u64;
        for i in 0..200_000u64 {
            let y = *lcg.pick(&years);
            let mo = lcg.next() % 15;
            let d = lcg.next() % 33;
            let h = lcg.next() % 26;
            let mi = lcg.next() % 61;
            let s = lcg.next() % 62;
            let sep = if lcg.next().is_multiple_of(4) {
                'T'
            } else {
                ' '
            };
            let frac = if lcg.next().is_multiple_of(3) {
                format!(".{:09}", lcg.next() % 1_000_000_000)
            } else {
                String::new()
            };
            let core = format!("{y:04}-{mo:02}-{d:02}{sep}{h:02}:{mi:02}:{s:02}{frac}");
            let text = match lcg.next() % 15 {
                0 => format!("{core}{}", lcg.pick(&offs)),
                1 => format!("{core} {}", lcg.pick(&offs)),
                2 => format!("{core} {}", lcg.pick(&toks)),
                3 => {
                    if lcg.next().is_multiple_of(2) {
                        format!("  {core}  ")
                    } else {
                        core
                    }
                }
                4 => format!("{y:04}-{mo:02}-{d:02}"),
                5 => format!("{core} {}", lcg.pick(&["X", "+", "-", ".", "UTC+3x", "Zz"])),
                6 => {
                    let len = 1 + (lcg.next() % 28) as usize;
                    (0..len)
                        .map(|_| gchars[(lcg.next() % gchars.len() as u64) as usize])
                        .collect()
                }
                7 => format!("{core}{}", lcg.pick(&offs)),
                8 => format!("{core} {} {}", lcg.pick(&offs), lcg.pick(&toks)),
                9 => format!("{core}{} {}", lcg.pick(&offs), lcg.pick(&toks)),
                // Date-only shapes the identity reference used to
                // share with the fast path only by construction:
                // trailing-space dates, signed/2-digit years,
                // offsets glued onto the date, and named zones
                // (with signs inside the name) after the date.
                10 => {
                    let date = format!("{y:04}-{mo:02}-{d:02}");
                    match lcg.next() % 3 {
                        0 => format!("{date} "),
                        1 => format!("  {date}"),
                        _ => format!("{date}  "),
                    }
                }
                11 => match lcg.next() % 3 {
                    0 => format!("+{y:04}-{mo:02}-{d:02}"),
                    1 => format!("-{y:04}-{mo:02}-{d:02}"),
                    _ => format!("{:02}-{mo:02}-{d:02}", y.rem_euclid(100)),
                },
                12 => format!("{y:04}-{mo:02}-{d:02}{}", lcg.pick(&offs)),
                13 => format!("{y:04}-{mo:02}-{d:02} {}", lcg.pick(&toks)),
                // Malformed offsets glued onto the date: doubled
                // or mixed signs, sign/Z after the offset,
                // trailing junk. PostgreSQL refuses every one
                // (oracle-verified; the directed test above pins
                // the verdict, this arm pins fast/general agree).
                _ => format!(
                    "{y:04}-{mo:02}-{d:02}{}",
                    lcg.pick(&[
                        "++05:30",
                        "+-05:30",
                        "+ +05:30",
                        "+05:30+",
                        "+0530+",
                        "+05:30Z",
                        "+05:30x",
                        "+05:30:00Z",
                    ])
                ),
            };
            let zone = &zones[(i % 4) as usize];
            cases += 1;
            let a = parse_timestamptz_ns(&text, zone.clone());
            let b = old_parse(&text, zone.clone());
            match (a, b) {
                (Ok(x), Ok(y)) => assert_eq!(x, y, "ns mismatch for {text:?}"),
                (Err(e1), Err(e2)) => {
                    assert_eq!(
                        format!("{e1:?}"),
                        format!("{e2:?}"),
                        "error mismatch for {text:?}"
                    )
                }
                (a, b) => panic!("result kind mismatch for {text:?}: new={a:?} old={b:?}"),
            }
        }
        assert_eq!(cases, 200_000);
        // directed near-misses for the fast-path shape: leap
        // validity, field ranges, offset forms/ranges, fraction
        // truncation (>9 digits falls back), boundary years.
        for text in [
            "2024-02-29 12:00:00+00",
            "2023-02-29 12:00:00+00",
            "2024-02-30 12:00:00+00",
            "2024-04-31 12:00:00Z",
            "2024-01-01 24:00:00+00",
            "2024-01-01 23:60:00+00",
            "2024-01-01 23:59:60+00",
            "2024-01-01 23:59:59+24:00",
            "2024-01-01 23:59:59+23:59:59",
            "2024-01-01 23:59:59+23:59:60",
            "2024-01-01 23:59:59.1234567895+00",
            "2024-01-01 23:59:59.123456789+05:30",
            "2024-01-01T23:59:59-0000",
            "2024-01-01 23:59:59+00:00:00",
            "2024-01-01 23:59:59+0",
            "2024-01-01 23:59:59+000",
            "2024-01-01 23:59:59z",
            "2024-01-01 23:59:59Zz",
            "0000-01-01 00:00:00+00",
            "1677-09-21 00:12:43.145224193+00",
            "1677-09-21 00:12:43.145224192+00",
            "2262-04-11 23:47:16.854775807+00",
            "2262-04-11 23:47:16.854775808+00",
            "9999-12-31 23:59:59+00",
            "2024-01-01 12:00:00",
            "2024-01-01T12:00:00",
            " 2024-01-01 12:00:00+00 ",
            "2024-01-01 12:00:00.000000001-05:30",
            "2024-01-01 12:00:00+00 BC",
            "2024-01-01 12:00:00 PST",
            "2024-01-01 12:00:00 +00",
            "2024-01-01t12:00:00+00",
            "2024-1-01 12:00:00+00",
            "2024-01-01 12:00:00.+00",
            "2024-03-10",
            "2024-03-10 ",
            "2024-03-10+05:30",
            "2024-03-10+05",
            "2024-03-10-05:30",
            "2024-03-10 PST",
            "2024-03-10 UTC+3",
            "2024-03-10 America/New_York",
            "2024-03-10 Etc/GMT+5",
            "+2024-03-10",
            "24-03-10",
            "2024-3-1+05:30",
            "2024-03-10++05:30",
            "2024-03-10++05",
            "2024-03-10++0530",
            "2024-03-10+-05:30",
            "2024-03-10+ +05:30",
            "2024-03-10+05:30+",
            "2024-03-10+0530+",
            "2024-03-10+05:30Z",
            "2024-03-10+05:30x",
            "2024-03-10+05:30:00",
        ] {
            for zone in &zones {
                cases += 1;
                let a = parse_timestamptz_ns(text, zone.clone());
                let b = old_parse(text, zone.clone());
                match (a, b) {
                    (Ok(x), Ok(y)) => assert_eq!(x, y, "directed ns mismatch for {text:?}"),
                    (Err(e1), Err(e2)) => assert_eq!(
                        format!("{e1:?}"),
                        format!("{e2:?}"),
                        "directed error mismatch for {text:?}"
                    ),
                    (a, b) => {
                        panic!("directed kind mismatch for {text:?}: new={a:?} old={b:?}")
                    }
                }
            }
        }
        assert_eq!(cases, 200_000 + 56 * 4);
    }

    /// microbench (explicit run only): dominant-shape parse
    /// cost, fast path vs the general parser main uses.
    /// `cargo test --release --lib parse_timestamptz_microbench -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn parse_timestamptz_microbench() {
        let zone = crate::sql::tz::Zone::utc();
        let texts = [
            "2024-06-15 12:00:00+00",
            "2024-06-15 12:00:00.123456+05:30",
            "2024-06-15 12:00:00Z",
            "2024-06-15 12:00:00",
        ];
        for text in texts {
            let n = 200_000u64;
            let t0 = std::time::Instant::now();
            let mut acc: i64 = 0;
            for _ in 0..n {
                acc ^= parse_timestamptz_ns(text, zone.clone()).expect("parse");
            }
            let fast_ns = t0.elapsed().as_nanos() as f64 / n as f64;
            let t0 = std::time::Instant::now();
            for _ in 0..n {
                acc ^= parse_timestamp_ns(text).unwrap_or(0);
            }
            let gen_ns = t0.elapsed().as_nanos() as f64 / n as f64;
            eprintln!(
                "MICROBENCH {text:?} tstz_fast={fast_ns:.1}ns general={gen_ns:.1}ns acc={acc}"
            );
        }
    }
}
