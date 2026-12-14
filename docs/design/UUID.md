# UUID / GUID column type (KDB-PARITY item 5)

> Status: **implemented**. Follows the integration pattern of
> [`NUMERIC-TYPES.md`](NUMERIC-TYPES.md) (type layer → SQL layer → executor
> → wire → catalog → WAL → tests). This document records the two decisions
> that a reader of the code cannot infer from the type table alone: the
> NULL sentinel and the replication-protocol bump.

## 1. Storage and memory

- `ColumnType::Uuid` is a fixed 16-byte column: one flat, headerless
  little-endian file per partition per day, like every other fixed-width
  type. `ColumnDef::fixed_width()` is `16`.
- In memory the value is `#[repr(transparent)] struct Uuid([u8; 16])`
  (`src/uuid.rs`), alignment 1, so mmap bytes are borrowed zero-copy via
  `Partition::uuid_column()` → `ColumnSlice::Uuid(&[Uuid])`. No byte
  swapping: the on-disk, in-memory and PostgreSQL binary forms are the
  same 16 bytes in network field order.
- The canonical `.schema` token is `uuid`. `guid` is accepted as a parse
  alias and normalised to `uuid`; `as_str()` always reports `uuid`.

## 2. NULL sentinel — deviation from PostgreSQL

kdb+ represents a null GUID as the **all-zero GUID**. PostgreSQL does
not reserve any bit pattern: `00000000-0000-0000-0000-000000000000` is an
ordinary storable value. Following the project's in-band-sentinel
convention for every other fixed-width type (`NUMERIC-TYPES.md` §5.1),
v1 chooses the all-zero UUID as the NULL sentinel, matching kdb+ and
costing one otherwise-representable value.

Consequences (all covered by `tests/uuid_types.rs`):

- `UUID_NULL = Uuid([0; 16])` is written to disk for SQL `NULL`, and a
  stored all-zero value reads back as `NULL` (`IS NULL` is true).
- A **genuine** all-zero value on any value-bearing write path
  (SQL literal/cast, bind parameter, INSERT, COPY-in, ALTER default)
  is rejected with `Error::Overflow("uuid all-zero value is reserved for
  NULL")` → SQLSTATE `22003`, never silently turned into NULL.
- `Uuid::parse` accepts PostgreSQL's other text spellings (case-insensitive
  hyphens, bare 32-hex, `{}` braces, `urn:uuid:` prefix) and emits the
  canonical lowercase `8-4-4-4-12` form on output. `from_binary` requires
  exactly 16 bytes.

This is the single documented PostgreSQL deviation of the type. If a
future version wants full PostgreSQL fidelity, it must move UUID to an
out-of-band NULL bitmap (a storage-format change) — do not reuse another
in-band pattern, which would just move the collision.

## 3. Wire and catalog

- PostgreSQL OID **2950**, `typlen = 16`, `typtype = 'U'`, type names
  `uuid` / `pg_catalog.uuid`. A builtin `(2950, "uuid", 16, "U")` row is
  added to the virtual `pg_type` table.
- Binary results/fields carry the raw 16 bytes; text results carry the
  canonical spelling. `gen_random_uuid()` and its `gen_random_guid()`
  alias are zero-argument volatile functions returning `SqlType::Uuid`.
- Both COPY directions are supported: binary COPY-in decodes exactly 16
  bytes per field (rejecting other widths as a data error), binary
  COPY-out writes a 16-byte field, and text COPY uses the canonical form.

## 4. WAL and replication — protocol v4

`src/repl/record.rs` adds:

- column data tag **12** (`TAG_UUID`): 16 raw bytes per row after the tag;
  bytes are the same on-disk/wire representation. Tag 12 is the next free
  value after the numeric tags 8–11, so an older reader sees an unknown
  tag and fails closed.
- default schema tag **11** (`DEFAULT_TAG_UUID`): 16 raw bytes for a UUID
  column default, so `CREATE TABLE`/`ALTER TABLE` with a UUID default
  replicate byte-exactly.

`PROTO_VERSION` is bumped **3 → 4** (`src/repl/net.rs`). This is a
stop-all upgrade, as v2 → v3 was: a v3 follower cannot decode tag 12/11
and would silently skip UUID WAL records while ACKing progress, leaving
it diverged. Refusing the handshake is the only safe answer; there is
no rolling compatibility or downgrade. `docs/REPLICATION.md` and
`docs/OPERATIONS.md` carry the same version reference.

## 5. Executor notes

- Joins hash the 16 raw bytes via a dedicated `KeyMode::Uuid`
  (`stream_hash_raw`), avoiding the borrowed-`&str` lifetime problems of
  reusing the text key mode.
- GROUP BY and DISTINCT route UUID keys through the generic path
  (like `numeric`), because a 128-bit UUID has no packed `u64` grouping
  word; the typed packed path would otherwise raise an internal error.
- `CLUSTER BY` still accepts only `Symbol` columns. UUID columns may
  coexist in clustered tables and survive DELETE tombstones/seals; UUID
  itself is not a cluster key in v1.
- Retyping to/from UUID has no implicit conversion: `ALTER ... TYPE UUID`
  requires a `USING` expression that yields a UUID (or UUID text).

## 6. Tests

`tests/uuid_types.rs` covers literals/casts (including the `GUID` alias),
NULL and all-zero rejection, malformed-text and bad-binary failures,
comparisons/bytewise ordering, GROUP BY/DISTINCT/COUNT(DISTINCT)/joins,
`gen_random_uuid()`, INSERT, binary COPY in/out, ALTER ADD/DROP,
CLUSTER BY + DELETE, WAL encode/decode and replica apply, the v4 protocol
constant, offline backup/restore, and a PostgreSQL wire round trip
(text + typed OID 2950 + binary COPY, the protocol psycopg uses).
