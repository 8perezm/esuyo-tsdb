use super::*;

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
