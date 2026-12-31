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

    /// A table or column name whose escaped on-disk file stem, plus the
    /// longest derived file suffix the engine appends to it, would
    /// exceed the filesystem NAME_MAX (255 bytes) — see
    /// `MAX_FILE_STEM_LEN` (208 bytes) in `types.rs` (#581).
    #[error(
        "table or column name too long: {0:?} (escaped file name exceeds 208 bytes, \
         the limit that leaves room for derived file suffixes within \
         NAME_MAX; shorten the name or remove dots)"
    )]
    NameTooLong(String),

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

    /// A symbol contained a NUL byte (or the dictionary grew past `u32` indexes).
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

    /// An atomic publish renamed the new bytes into place but the
    /// follow-up directory fsync failed (#416): the publish may or may
    /// not be durable — it is **not** a clean "not published" outcome.
    /// Callers must re-read the target and retry idempotently.
    #[error("uncertain atomic publish: {0}")]
    UncertainPublish(String),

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

    /// An ambiguous function call: overload resolution found more
    /// than one candidate, e.g. `date_trunc(unknown, unknown)` or
    /// `to_char(unknown, unknown)`. Mapped to PostgreSQL's `42725`
    /// (`ambiguous_function`) on the wire; the payload is the full
    /// PostgreSQL message (`function ... is not unique`), surfaced
    /// unchanged with no `operator does not exist:` prefix.
    #[error("{0}")]
    AmbiguousFunction(String),

    /// Division (or modulo) by zero, integer and float alike
    /// (PostgreSQL raises `22012` for float division by zero too,
    /// except `NaN / 0` which yields NaN).
    #[error("division by zero")]
    DivisionByZero,

    /// A float mathematical function was called outside its domain
    /// (`sqrt` of a negative, `ln`/`log` of a non-positive,
    /// `power` domain violations). The message is the PostgreSQL
    /// wording; the wire code is `2201F` (sqrt/power) or `2201E`
    /// (log/ln, identified by the message prefix).
    #[error("{0}")]
    FloatDomain(String),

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

    /// Replication could not complete an operation (WAL disabled for
    /// a leader, snapshot on an in-memory engine, …). An ack-mode
    /// timeout is `OutcomeUnknown`, not this: the write applied.
    #[error("replication error: {0}")]
    Repl(String),

    /// A storage-tier root is missing/unmounted/unaccessible, or a
    /// partition directory is unexpectedly missing. Surfaced over
    /// PostgreSQL as SQLSTATE `58030` (io_error) — distinct from
    /// `CorruptColumnFile` so callers do not mistake media loss for
    /// torn column bytes.
    #[error("tier unavailable: {0}")]
    TierUnavailable(String),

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
    /// (see <https://tsdb.esuyo.com/docs/reference/error-codes/>).
    #[error("canceling statement due to {0}")]
    Cancelled(&'static str),

    /// A write was logged, proposed or committed locally but its
    /// outcome is unknown — it may or may not have been committed
    /// before a leader change, timeout or interrupted publish. It
    /// was definitely NOT acknowledged as committed; the client
    /// must re-read (linearizable) and check whether the write
    /// applied before retrying. Surfaced over PostgreSQL as
    /// SQLSTATE `40003` (statement_completion_unknown), so drivers
    /// do not retry it automatically the way they retry `40001`.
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

    /// A recursive CTE referenced itself where PostgreSQL forbids it
    /// (more than once in the recursive term, or inside its
    /// non-recursive term). Surfaced as SQLSTATE `42P19`
    /// (`invalid_recursion`).
    #[error("{0}")]
    InvalidRecursion(String),

    /// A `TABLESAMPLE` percentage outside 0–100. Surfaced as
    /// SQLSTATE `2202H` (`invalid_tablesample_argument`).
    #[error("{0}")]
    InvalidTablesampleArgument(String),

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

    /// `lastval()` was called before any `nextval` in this session
    /// (or after `DISCARD ALL` / `DISCARD SEQUENCES` cleared the
    /// session's sequence state). Surfaced as SQLSTATE `55000`,
    /// matching PostgreSQL's "lastval is not yet defined in this
    /// session".
    #[error("lastval is not yet defined in this session")]
    LastvalUndefined,

    /// A statement would have to materialise more rows than the documented
    /// per-statement limit (currently `DELETE ... RETURNING`). The statement
    /// is rejected *before* it changes any data — nothing is deleted and no
    /// staging files are written. Surfaced over PostgreSQL as SQLSTATE
    /// `53200` (out of memory).
    #[error("result would exceed the per-statement memory limit: {0}")]
    ResultTooLarge(String),

    /// A `RELEASE SAVEPOINT` / `ROLLBACK TO SAVEPOINT` named a
    /// savepoint that does not exist in the current explicit
    /// transaction block (design the transactions design notes). Surfaced over
    /// PostgreSQL as SQLSTATE `3B001` (invalid_savepoint_specification).
    #[error("savepoint {0:?} does not exist")]
    InvalidSavepoint(String),

    /// Permission denied for the effective role (multi-user access
    /// control, see `sql::roles`). The payload is the full
    /// PostgreSQL-worded message (e.g. `permission denied for table
    /// "t"`). Surfaced over the wire as SQLSTATE `42501`
    /// (`insufficient_privilege`).
    #[error("{0}")]
    PermissionDenied(String),

    /// A named role does not exist. Surfaced over the wire as
    /// SQLSTATE `42704` (`undefined_object`), PostgreSQL's code for
    /// `role "x" does not exist`.
    #[error("role {0:?} does not exist")]
    UndefinedRole(String),

    /// A role/object being created already exists. Surfaced over the
    /// wire as SQLSTATE `42710` (`duplicate_object`).
    #[error("{0}")]
    DuplicateObject(String),
    /// An invalid grant operation: a role-membership grant that would
    /// create a cycle or a self-membership. Surfaced over PostgreSQL
    /// as SQLSTATE `0LP01` (`invalid_grant_operation`), as in
    /// PostgreSQL 18.
    #[error("{0}")]
    InvalidGrantOperation(String),

    /// A parameter value is invalid in context (e.g. `SET ROLE` /
    /// `SET SESSION AUTHORIZATION` naming a role that does not
    /// exist). Surfaced over PostgreSQL as SQLSTATE `22023`
    /// (`invalid_parameter_value`), as in PostgreSQL.
    #[error("{0}")]
    InvalidParameterValue(String),

    /// A read-only server parameter was assigned (`SET is_superuser`,
    /// `set_config('is_superuser', ...)`). PostgreSQL reports
    /// SQLSTATE `55P02` (`parameter "is_superuser" cannot be changed`).
    #[error("{0}")]
    ParameterCannotBeChanged(String),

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

    /// A materialized view was read before it was populated
    /// (`CREATE MATERIALIZED VIEW ... WITH NO DATA`, or after
    /// `REFRESH MATERIALIZED VIEW ... WITH NO DATA`). PostgreSQL
    /// raises SQLSTATE `55000` ("object_not_in_prerequisite_state")
    /// with the message `materialized view "name" has not been
    /// populated`.
    #[error("materialized view {0:?} has not been populated")]
    MatViewNotPopulated(String),

    /// A statement treated an object as the wrong kind of relation:
    /// writing into a materialized view (INSERT/UPDATE/DELETE/
    /// TRUNCATE), `DROP TABLE` on a materialized view, or
    /// `DROP MATERIALIZED VIEW` on a plain table. PostgreSQL raises
    /// SQLSTATE `42809` (`wrong_object_type`).
    #[error("wrong object type: {0}")]
    WrongObjectType(String),

    /// A DROP was refused because named materialized views depend on
    /// the table being dropped. PostgreSQL raises SQLSTATE `2BP01`
    /// (`dependent_objects_still_exist`); `... CASCADE` drops the
    /// dependents first.
    #[error("dependent objects: {0}")]
    DependentObjects(String),

    /// A statement that cannot join an explicit transaction block (matview
    /// DDL / REFRESH) was issued while the session is inside `BEGIN`.
    /// PostgreSQL raises SQLSTATE `25001` (`active_sql_transaction`).
    #[error("cannot run inside an explicit transaction block: {0}")]
    ActiveTransaction(String),
    /// A statement PostgreSQL forbids inside a transaction block
    /// (currently `BACKUP TO`, HIGH-4) was issued inside an explicit
    /// `BEGIN`. Surfaced over PostgreSQL as SQLSTATE `25001`
    /// (`active_sql_transaction`), as in PostgreSQL.
    #[error("{0}")]
    InExplicitTransaction(String),
    /// A statement that can only run inside a transaction block was
    /// issued outside one (currently `LOCK TABLE`). Surfaced over
    /// PostgreSQL as SQLSTATE `25P01`
    /// (`no_active_sql_transaction`), as in PostgreSQL.
    #[error("{0}")]
    NoActiveTransaction(String),
    /// User-controlled nesting/chaining exceeded the explicit stack
    /// depth bound (UNION legs, expression nesting, parentheses,
    /// CASE/function nesting, join chains, ...). Raised *before* any
    /// recursion over the shape runs, so a hostile statement gets a
    /// clean error instead of overflowing a worker stack and
    /// aborting the whole process. Surfaced over PostgreSQL as
    /// SQLSTATE `54001` (statement_too_complex), mirroring
    /// PostgreSQL's "stack depth limit exceeded".
    #[error("stack depth limit exceeded: {0}")]
    StackDepthExceeded(String),
}

/// Convenience alias used throughout the crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Re-wrap an I/O error with the path that produced it, preserving
/// the io error kind (NotFound stays NotFound) so a vanished-file
/// race names the exact file instead of a bare "No such file or
/// directory" with no path.
pub(crate) fn io_path(e: std::io::Error, path: &std::path::Path) -> Error {
    Error::Io(std::io::Error::new(
        e.kind(),
        format!("{}: {}", path.display(), e),
    ))
}

/// Add operation context to an error, preserving the error variant
/// (and the io kind for [`Error::Io`]) so kind/variant-based
/// tolerance checks keep working: a `CorruptLog` stays a
/// `CorruptLog`, never downgraded to a generic io error.
pub(crate) fn with_ctx(e: Error, context: String) -> Error {
    match e {
        Error::Io(io) => Error::Io(std::io::Error::new(io.kind(), format!("{context}: {io}"))),
        Error::CorruptLog(m) => Error::CorruptLog(format!("{context}: {m}")),
        Error::CorruptColumnFile(m) => Error::CorruptColumnFile(format!("{context}: {m}")),
        Error::LogGap(m) => Error::LogGap(format!("{context}: {m}")),
        Error::SchemaMismatch(m) => Error::SchemaMismatch(format!("{context}: {m}")),
        Error::InvalidSchemaFile(m) => Error::InvalidSchemaFile(format!("{context}: {m}")),
        other => Error::Io(std::io::Error::other(format!("{context}: {other}"))),
    }
}
