//! Error type for the storage engine.

use crate::types::Date;

/// Errors returned by esuyo-tsdb operations.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// An underlying I/O error.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    /// A memory-map creation error (rendered as text, as `memmap2` error types differ across versions).
    #[error("mmap error: {0}")]
    Mmap(String),

    /// A table or column name is empty, contains path separators/control characters, or is otherwise unsafe.
    #[error("invalid table or column name: {0:?}")]
    InvalidName(String),

    /// A date string or (year, month, day) triple is not a valid calendar date.
    #[error("invalid date: {0:?}")]
    InvalidDate(String),

    /// A column type string is not one of `bool`, `long`, `float`, `symbol`, `timestamp`.
    #[error("invalid column type: {0:?}")]
    InvalidColumnType(String),

    /// Two columns in a schema share the same name.
    #[error("duplicate column: {0:?}")]
    DuplicateColumn(String),

    /// A schema must declare at least one column.
    #[error("empty schema")]
    EmptySchema,

    /// No on-disk partition carries a `.schema` file for this table.
    #[error("table not found: {0:?}")]
    TableNotFound(String),

    /// A column accessor was asked for a column that is not in the schema.
    #[error("unknown column: {0:?}")]
    UnknownColumn(String),

    /// A column was touched through an accessor (or supplied in a batch) of the wrong type.
    #[error("column type mismatch for {column:?}: expected {expected}, found {found}")]
    ColumnTypeMismatch {
        /// Column name.
        column: String,
        /// Type declared in the schema.
        expected: crate::types::ColumnType,
        /// Type actually found.
        found: crate::types::ColumnType,
    },

    /// A batch did not supply exactly one vector per schema column.
    #[error("batch column count mismatch: expected {expected} columns, got {found}")]
    BatchColumnCountMismatch {
        /// Number of schema columns.
        expected: usize,
        /// Number of columns supplied in the batch.
        found: usize,
    },

    /// Columns within a batch did not all have the same length.
    #[error("batch column length mismatch for {column:?}: expected {expected} rows, got {found}")]
    BatchLengthMismatch {
        /// Name of the offending column.
        column: String,
        /// Length of the first column (the expected row count).
        expected: usize,
        /// Length of the offending column.
        found: usize,
    },

    /// The partition has been closed (sealed) and no longer accepts appends.
    #[error(
        "partition {0} is closed: late rows for a closed/compressed date are refused \
         (a closed partition is immutable and there is no reopen; send the rows to a \
         newer date or a separate table, or restore a backup taken before the \
         partition was closed and re-apply them there before compressing again)"
    )]
    PartitionClosed(Date),

    /// A symbol contained a newline (or the dictionary grew past `u32` indexes).
    #[error("invalid symbol: {0:?}")]
    InvalidSymbol(String),

    /// A raw symbol index was neither the null sentinel nor a known dictionary entry.
    #[error("symbol index out of range: {0}")]
    SymbolIndexOutOfRange(u32),

    /// A bool value was neither 0 nor 1.
    #[error("invalid bool value: {0} (expected 0 or 1)")]
    InvalidBoolValue(u8),

    /// The `.schema` file found on disk disagrees with the in-memory schema.
    #[error("schema mismatch: {0}")]
    SchemaMismatch(String),

    /// A `.schema` file could not be read or parsed.
    #[error("invalid schema file: {0}")]
    InvalidSchemaFile(String),

    /// A data directory declares an on-disk format this build cannot
    /// read. Never guess across a format boundary: stop every node,
    /// upgrade all binaries, then restart.
    #[error("unsupported on-disk format: {0}")]
    UnsupportedFormat(String),

    /// A column file length is not a multiple of its fixed width, or columns disagree on row count.
    #[error("corrupt column file: {0}")]
    CorruptColumnFile(String),

    /// SQL text could not be parsed.
    #[error("parse error: {0}")]
    Parse(String),

    /// SQL constructs that are syntactically valid but not supported by the
    /// Phase 2a SQL engine (joins, subqueries, window functions, ...).
    #[error("unsupported SQL: {0}")]
    Unsupported(String),

    /// A SQL type error detected at plan time (or a failed runtime cast into
    /// a column). Reported instead of ever panicking on bad SQL input.
    #[error("type error: {0}")]
    TypeError(String),

    /// No operator/cast exists for the supplied operand types. Mapped to
    /// PostgreSQL's `42883` (`undefined_function`) on the wire: a query like
    /// `timestamp + integer` must be *refused*, never silently answered.
    #[error("operator does not exist: {0}")]
    UndefinedFunction(String),

    /// Integer division (or modulo) by zero. Float division follows IEEE-754.
    #[error("division by zero")]
    DivisionByZero,

    /// An integer arithmetic or aggregate result overflowed `i64`.
    #[error("integer overflow: {0}")]
    Overflow(String),

    /// A `CREATE TABLE` named a table that already exists (and neither
    /// `IF NOT EXISTS` nor `OR REPLACE` was given).
    #[error("table already exists: {0:?}")]
    TableExists(String),

    /// A replication log record cannot be applied at the current store
    /// position (`start_row` is ahead of the rows present): a gap in the
    /// ordered log. Applying never guesses across a gap.
    #[error("replication log gap: {0}")]
    LogGap(String),

    /// WAL / snapshot bytes are corrupt (bad CRC, torn framing in a sealed
    /// segment, undecodable payload, …). Returned as an error, never a panic.
    #[error("corrupt replication log: {0}")]
    CorruptLog(String),

    /// A write was attempted on a read-only replica / fenced node. The
    /// message names the leader address when known.
    #[error("read-only replica: {0}")]
    ReadOnlyReplica(String),

    /// A write was attempted on a database opened read-only (another
    /// process holds the data directory's writer lock). Reads remain
    /// available; recovery was skipped for this open.
    #[error("read-only: {0}")]
    ReadOnly(String),

    /// Replication could not complete an operation (ack-mode timeout,
    /// WAL disabled for a leader, snapshot on an in-memory engine, …).
    #[error("replication error: {0}")]
    Repl(String),

    /// Raft mode: this node is not the leader (or a deposed leader that
    /// lost quorum). The message names the current leader when known.
    /// Surfaced over PostgreSQL as SQLSTATE `25006`.
    #[error("not leader: {0}")]
    NotLeader(String),

    /// The statement was cancelled cooperatively: either the client
    /// sent a PostgreSQL CancelRequest (`"user request"`) or the
    /// statement deadline passed (`"statement timeout"`). Surfaced
    /// over PostgreSQL as SQLSTATE `57014`. A write cancelled before
    /// it was logged/proposed applied nothing; once a write is past
    /// that point it is no longer cancellable and completes instead
    /// (see `docs/PROTOCOL.md`).
    #[error("canceling statement due to {0}")]
    Cancelled(&'static str),

    /// Raft mode: a write was proposed but its outcome is unknown — it
    /// may or may not have been committed before a leader change or
    /// timeout. It was definitely NOT acknowledged as committed; the
    /// client must re-read (linearizable) and decide whether to retry.
    /// Surfaced over PostgreSQL as SQLSTATE `40001`.
    #[error("outcome unknown: {0}")]
    OutcomeUnknown(String),

    /// A transaction (atomic COPY, design §3/§6) committed against a
    /// schema version that is no longer current — a concurrent ALTER
    /// changed the table between the transaction's BEGIN and COMMIT.
    /// The whole transaction was discarded (zero rows landed); the
    /// client should retry the statement. Surfaced over PostgreSQL
    /// as SQLSTATE `40001` (serialization_failure).
    #[error("schema changed: {0}")]
    SchemaChanged(String),

    /// A schema change was refused because another object depends
    /// on the column being dropped or retyped: the designated
    /// timestamp column, or the `CLUSTER BY` column while the
    /// table is clustered (design §4.7). Also used when adding a
    /// `TIMESTAMP` column to a table that has no timestamp column
    /// (the new column would become designated). Surfaced over
    /// PostgreSQL as SQLSTATE `2BP01`
    /// (dependent_objects_still_exist).
    #[error("dependent column: {0}")]
    DependentColumn(String),

    /// An explicit NULL was supplied for a serial column's implied NOT NULL
    /// constraint (design decision D9, §10.8). Surfaced as SQLSTATE `23502`.
    #[error("not-null constraint: {0}")]
    NotNull(String),

    /// A PRIMARY KEY uniqueness violation (keyed tables). Surfaced over
    /// PostgreSQL as SQLSTATE `23505` (`unique_violation`); the message
    /// names the constraint/table/columns like PostgreSQL's
    /// `duplicate key value violates unique constraint "..."`.
    #[error("duplicate key value violates unique constraint {0}")]
    UniqueViolation(String),

    /// A CHECK constraint evaluated to FALSE for a row. Surfaced over
    /// PostgreSQL as SQLSTATE `23514` (`check_violation`); the message
    /// names the constraint like PostgreSQL's
    /// `new row for relation "..." violates check constraint "..."`.
    #[error("{0}")]
    CheckViolation(String),

    /// A FOREIGN KEY / referential-integrity violation. Surfaced over
    /// PostgreSQL as SQLSTATE `23503` (`foreign_key_violation`).
    #[error("{0}")]
    FkViolation(String),

    /// An explicit value was supplied for a GENERATED ALWAYS AS (...)
    /// STORED column. Surfaced over PostgreSQL as SQLSTATE `428C9`
    /// (`generated_always`).
    #[error("{0}")]
    GeneratedColumn(String),

    /// A named schema object (constraint, etc.) does not exist.
    /// Surfaced over PostgreSQL as SQLSTATE `42704` (`undefined_object`).
    #[error("{0}")]
    UndefinedObject(String),

    /// A named schema object already exists and collides with a new one.
    /// Surfaced over PostgreSQL as SQLSTATE `42710` (`duplicate_object`).
    #[error("{0}")]
    DuplicateObject(String),

    /// An invalid object definition (for example a generated column
    /// expression that is volatile or references another generated
    /// column). Surfaced as SQLSTATE `42P17` (`invalid_object_definition`).
    #[error("{0}")]
    InvalidObjectDefinition(String),

    /// An aggregate or window function appeared where PostgreSQL
    /// forbids it (e.g. a CHECK expression). Surfaced as SQLSTATE
    /// `42803` (`grouping_error`).
    #[error("{0}")]
    GroupingError(String),

    /// A column reference invalid in its context (e.g. naming a
    /// generated column in COPY). Surfaced as SQLSTATE `42P10`
    /// (`invalid_column_reference`).
    #[error("{0}")]
    InvalidColumnReference(String),

    /// An `ON CONFLICT` clause named a conflict target (columns or
    /// constraint) that matches no PRIMARY KEY of the target table.
    /// Surfaced as SQLSTATE `42P10`
    /// (`invalid_column_reference`, PostgreSQL's code for "there is no
    /// unique or exclusion constraint matching the ON CONFLICT
    /// specification").
    #[error(
        "there is no unique or exclusion constraint matching the ON CONFLICT specification: {0}"
    )]
    ConflictTargetMismatch(String),

    /// A keyed table's in-memory PRIMARY KEY index would exceed its
    /// configured bound (key count / key bytes). The statement is
    /// rejected before anything is logged or appended. Surfaced as
    /// SQLSTATE `53400` (`configuration_limit_exceeded`).
    #[error("primary-key index limit exceeded: {0}")]
    PkIndexLimit(String),

    /// `currval` was called for a sequence this session has not advanced
    /// with `nextval` (design §10.6). Surfaced as SQLSTATE `55000`.
    #[error("currval of sequence {0} is not yet defined in this session")]
    SeqUndefined(String),

    /// A statement would have to materialise more rows than the documented
    /// per-statement limit (currently `DELETE ... RETURNING`). The statement
    /// is rejected *before* it changes any data — nothing is deleted and no
    /// staging files are written. Surfaced over PostgreSQL as SQLSTATE
    /// `53200` (out of memory).
    #[error("result would exceed the per-statement memory limit: {0}")]
    ResultTooLarge(String),

    /// A `RELEASE SAVEPOINT` / `ROLLBACK TO SAVEPOINT` named a
    /// savepoint that does not exist in the current explicit
    /// transaction block (design `TRANSACTIONS.md`). Surfaced over
    /// PostgreSQL as SQLSTATE `3B001` (invalid_savepoint_specification).
    #[error("savepoint {0:?} does not exist")]
    InvalidSavepoint(String),

    /// A `NOTIFY`/`pg_notify` payload exceeded PostgreSQL's 8000-byte
    /// limit (`payload string too long`). Surfaced over PostgreSQL
    /// as SQLSTATE `54000` (program_limit_exceeded), as in PostgreSQL.
    #[error("payload string too long")]
    PayloadTooLong,

    /// A row/table lock requested with `NOWAIT` (or a bounded wait)
    /// could not be obtained because another transaction holds a
    /// conflicting lock. Surfaced over PostgreSQL as SQLSTATE
    /// `55P03` (lock_not_available), as in PostgreSQL.
    #[error("could not obtain lock: {0}")]
    LockNotAvailable(String),

    /// A lock wait would close a deadlock cycle. Surfaced over
    /// PostgreSQL as SQLSTATE `40P01` (deadlock_detected).
    #[error("deadlock detected: {0}")]
    DeadlockDetected(String),
}

/// Convenience alias used throughout the crate.
pub type Result<T> = std::result::Result<T, Error>;
