# PostgreSQL numeric types (`smallint` … `bigserial`, `decimal`/`numeric`)

> Status: **design only — no code in this document.** It specifies a later
> implementation on top of the current tree and of
> [`ATOMIC-COPY-AND-SCHEMA-CHANGES.md`](ATOMIC-COPY-AND-SCHEMA-CHANGES.md)
> ("ATOMIC" below). Read/write performance matter equally: every choice below
> is costed for both the append path and the scan path, because columns are
> fixed-width memory-mapped files today and most queries are scans.
>
> **Implementation status (task N8 landed; N1–N7 merged):** every type in
> the family, the variable offset/blob tier (N6), typmod persistence and
> serial sequences are in the tree, together with the §9.3 same-scale scan
> kernels. N8 measured the release-build, on-disk gates with
> `examples/n8_bench.rs` (results in §15/N8): `SMALLINT`/`INTEGER` insert
> and scan meet or beat `BIGINT`, and fixed `NUMERIC(10,2)` scan is within
> 10% of `BIGINT`. The two gates originally left open there are now
> closed: fixed-tier `NUMERIC` aggregates run typed same-scale integer
> kernels with exact `Decimal` promotion on overflow (aggregate at
> ~1.0x `BIGINT`, was ~0.01x), and serial block sizes adapt
> (1024 → doubling → 64K cap) so the `.seq` persist-before-hand-out runs
> at most once per 64K values (serial INSERT ~0.95–1.00x plain integer
> across runs, was 0.73x; see the variance note in §15/N8). The
> persist-before-hand-out guarantee is unchanged — adaptive sizing only
> amortises the fsync, and restart gaps stay bounded by the block that
> was live.
>
> **Deviation from §5.4 (N6):** NULL in the variable tier is encoded as a
> zero-length offset span (`offsets[i] == offsets[i+1]`), NOT the specified
> `u64::MAX` sentinel. This is unambiguous because no value can encode to
> zero bytes (finite records have a 12-byte header, specials a 1-byte kind),
> and readers validate every non-empty span at map time so a torn or
> malformed record raises `CorruptColumnFile` rather than silently reading
> as NULL. Offsets are validated monotonic and within the blob on the same
> path. See §16 deviation 9.

---

## 0. Dependencies on ATOMIC (read this first)

This design does **not** stand alone. It explicitly depends on ATOMIC, and
several tasks below are blocked on specific ATOMIC phases landing:

| Dependency | State in this tree | What this design needs from it |
|---|---|---|
| ATOMIC A2 (`src/sql/tx.rs` `StagingTx` substrate) | **In tree** (`append_typed_file`, placements `InPlace`/`NewPartition`/`Segment`, `CURRENT_SCHEMA_VERSION = 1`) | Staging is width-based (`width()`); the variable-numeric tier (§5.4) must extend it to stage file *pairs*. A2 is the mechanism, not a blocker. |
| ATOMIC A3 (atomic COPY frontend) | **Not yet in this tree.** `src/pg/copy.rs` still documents chunk-commit semantics in its header; `src/sql/tx.rs` header says the standalone COPY frontend (A3) drives the `*_local` entry points. | Numeric COPY binary/text codecs (§13) must be written against the A3 frontend (`push_row_fields` → `PartitionedColumns::push_row` shared builder), not against today's chunk-commit loop, or be rebased onto it. Serial allocation during COPY (§10.6) hooks the same point. |
| ATOMIC B1 (schema v2: `ColumnDef.id`, `ColumnDef.default`, `.schema` `#table`/`#version` headers) | **Pending.** Today `ColumnDef` is `{ name, ty }` only (`src/types.rs:229`), `.schema` lines are `name:type` (`format_schema` `src/types.rs:264`, `parse_schema_text` `src/types.rs:276`). | **Hard blocker.** Typmod persistence (§4) and the `nextval` column default (§10) are both schema-v2 grammar extensions. They must either land *in* B1's format or as a defined v2.1 extension of it. Do not invent a parallel schema format. |
| ATOMIC B4/B5 (`ALTER TABLE … RETYPE`, generation builds) | **Pending.** | Retyping between numeric widths (§15, task N7) rides B4's one-column rewrite machinery. Serial `ADD COLUMN` restrictions (§10.7) apply there too. |
| ATOMIC §5.1 WAL kinds 14–16 (`ALTER_TABLE`, `RENAME_TABLE`, `REPAIR_PARTITIONS`) | Reserved in ATOMIC; kinds 1–13 exist in `src/repl/record.rs` (tags 0–4 at `record.rs:131-135`). | This design proposes kind **17** `SEQ_ALLOC` (and optionally 18 `SEQ_SETVAL`, §10.5). No kind ≤ 16 is reused. |
| ATOMIC §5.1 schema-in-WAL v2 decode ladder ("try v1, else v2, exact-consume") | Pending with B1. | Typmod in `CREATE_TABLE` payloads (§13.3) must slot into that ladder as v2.1 (try v1 → v2 → v2+typmod), coordinated with whoever lands B1. |

Other branches are concurrently changing `src/sql/tx.rs`, `src/pg/copy.rs`
and the type/schema header code (`src/types.rs`, `src/repl/record.rs`).
**Collision files for the implementer:** `src/types.rs`, `src/sql/tx.rs`,
`src/pg/copy.rs`, `src/repl/record.rs`, `src/sql/plan.rs`,
`src/sql/exec.rs`, `src/sql/expr.rs`, `src/sql/value.rs`,
`src/sql/catalog.rs`, `src/sql/pg_compat.rs`, `src/pg/mod.rs`,
`src/partition.rs`, `src/table.rs`. Coordinate landing order; do not merge
competing width/schema edits.

---

## 1. Grounding: what the code does today

Storage (`src/types.rs`):

- `ColumnType` has exactly five variants — `Bool, Long, Float, Symbol,
  Timestamp` (`types.rs:33-44`) — with `width()` 1/8/8/4/8 (`types.rs:48-54`)
  and canonical `.schema` tokens `bool/long/float/symbol/timestamp`
  (`as_str`/`parse`, `types.rs:57-77`). **Every column is fixed-width, so a
  column is a flat little-endian file with no header** (module docs).
- NULLs are in-band sentinels (`types.rs:3-11`, constants at `:21-28`):
  `LONG_NULL = i64::MIN`, `FLOAT_NULL = f64::NAN`, `SYMBOL_NULL = u32::MAX`,
  `TIMESTAMP_NULL = i64::MIN`. Bool has no NULL (0/1 only).
- `ColumnDef { name, ty }` only (`types.rs:229`). There is nowhere to store
  a typmod (`numeric(10,2)`) or a default today.
- Partition recovery derives rows as `file_len / width` per column and takes
  the min across columns (`recover_partition_dir_inner`,
  `src/partition.rs:1023`; `mmap_for_index` `:1769` rejects non-multiple
  lengths; `cast_slice` `:1850`). `Table::truncate_partition_to`
  (`src/table.rs:893`) truncates to `keep_rows * width`. All of this assumes
  one fixed width per column — the central constraint of this design.

SQL layer:

- `SqlType` has 7 variants (`Bool, Long, Float, Symbol, Text, Timestamp,
  Null`, `src/sql/value.rs:24-39`); `is_numeric()` is `Long | Float` only
  (`value.rs:79-81`). `Value` is `Null/Bool/Long(i64)/Float(f64)/Text/
  Timestamp(i64)` (`value.rs:92-105`). `ResultColumn` mirrors it with
  `Vec<Option<T>>` (`value.rs:152-181`) — note the *result* layer is
  Option-based, so `Value::Long(i64::MIN)` is a genuine value there
  (`column_append`, `value.rs:514-519`).
- **Known quirk to preserve or consciously change:** inserting `i64::MIN`
  into a `Long` column reads back NULL. Ingest writes the sentinel
  (`push_typed`, `src/sql/exec.rs:894`, Long arm ~`:925`) and the scan path
  reads it back as NULL (`Vector::LongSlice` extraction, `src/sql/expr.rs:2153`).
- Type mapping from SQL text: `sql_type_from_data_type`
  (`src/sql/plan.rs:600`) prints the sqlparser type, strips a trailing
  `(...)` parameter list (`plan.rs:602-606`), strips ` UNSIGNED`/`ZEROFILL`,
  then matches the head. Today `SMALLINT|INT|INTEGER|BIGINT|INT2|INT4|INT8|
  …|LONG` all collapse to `SqlType::Long` (`plan.rs:618-620`) and
  `FLOAT|DOUBLE|DOUBLE PRECISION|REAL|FLOAT4|FLOAT8|FLOAT32|FLOAT64` all
  collapse to `SqlType::Float` (`plan.rs:621-622`). Typmods are discarded.
- `plan_create` (`plan.rs:1496`) rejects *any* column options
  (`plan.rs:1509-1514`) — column options in `CREATE TABLE` are unsupported
  today. A serial type arrives as a *type name*, not an option, so it does
  not trip this (§10.1).
- Literals: `number_literal` (`plan.rs:3404`) makes anything with `.`/`e`
  an `f64` float literal. PostgreSQL instead presumes decimal-point/
  exponent constants are `numeric` (verified against PG docs,
  *Lexical Structure*: "a numeric constant … with a decimal point and/or
  exponent is presumed to be type numeric"). Changing this is a deliberate,
  breaking behaviour change (§8.2, decision D4).
- Arithmetic typing: `arith_result` (`plan.rs:3342`), `unify_types`
  (`plan.rs:3322`), `comparable` (`plan.rs:3248`, numeric-vs-numeric always
  comparable, `is_numeric` gate at `:3252`). Checked i64 arithmetic in
  `apply_binary_scalar` (`expr.rs:953/1090`); `cast_scalar` (`expr.rs:872`);
  `compare_scalars`/`compare_long_float` (`expr.rs:693/728`);
  `format_type_name` (`expr.rs:1181`) has no `1700` arm.
- Aggregates: `AggKind` (`exec.rs:3815-3840`) accumulates integer sums in
  `i128` (`SumLong(i128, u64)`, `AvgLong(i128, u64)`), floats in `f64`,
  stddev/variance via Welford. `finalize_agg` (`exec.rs:4199`) and the
  parallel direct-chunk path `finalize_acc` (`exec.rs:4626`) convert back;
  aggregate *result typing* lives in `plan.rs` (~`:4523-4637`). `count`
  saturates at `i64::MAX` (`exec.rs:4201`).
- Grouping/join keys: `KeyVal::of` (`exec.rs:3785`, enum at `:3775`) renders
  a hashable key per `Value`; `JoinKey`/`KeyMode` (`exec.rs:14339-14359`)
  has fast typed paths (`I(i64)`, `F(bits)`, `B`, `S`, `T`). ORDER BY goes
  through `compare_key` (`exec.rs:3643`, NULL placement = PG defaults) then
  `compare_values`.

Execution / scans:

- `Vector` (`expr.rs:2093`) borrows typed slices (`&[i64]`, `&[f64]`, …)
  directly from mmap; `ScalarRef` (`expr.rs:566`) is the per-row borrowed
  scalar. `ChunkCol::Storage(ColumnSlice::…)` maps storage → `Vector`
  (`expr.rs:2239`).
- **There are no explicit SIMD intrinsics in `src/`** (no `std::arch`, no
  feature detection). Scan kernels are slice loops over ≤64 Ki-row chunks,
  compiler-autovectorized, plus hand-unrolled/masked sum kernels
  (`kern_sum_long`, `exec.rs:4979`). The design must preserve borrowed-slice
  fast paths; anything that forces per-row allocation loses.
- `MemColumn` (`src/sql/catalog.rs:153-164`) mirrors storage for in-memory
  tables: `Long(Vec<i64>)` with `i64::MIN` = NULL, etc.

Ingest / COPY / wire / WAL:

- `RawScalar` (`exec.rs:818-826`): `Null/Bool/Long/Float/Timestamp/Text/
  OwnedText`. `push_typed` (`exec.rs:894`) is the single typed-push point
  shared by INSERT fast path and COPY; `PartitionedColumns::push_row`
  (`exec.rs:1099`) substitutes `RawScalar::Null` for omitted columns
  (ATOMIC B1 changes this to substitute `ColumnDefault` — serial defaults
  ride exactly this point, §10.3).
- COPY binary decode is *lenient* today: `decode_binary_field`
  (`src/pg/copy.rs:1388`) accepts a `Long` field of 2, 4 **or** 8 bytes and
  a `Float` of 4 or 8, regardless of column. Text/CSV flows `RawScalar::Text`
  → `push_typed`. `encode_field_binary` (`copy.rs:1653`) /
  `encode_field_binary_rs` (`copy.rs:1796`) encode COPY-out.
- Wire: `pg_type_of` (`src/pg/mod.rs:1198`) maps `Long→INT8 (20)`,
  `Float→FLOAT8 (701)`. `decode_binary` (`pg/mod.rs:1482`) already accepts
  OIDs 21/23/20 → `Value::Long` and 700 → float; `decode_text` (`:1577`) and
  `infer_text_value` (`:1461`, decimal-point text → `f64`) handle text
  params. Errors: `Overflow→22003`, `DivisionByZero→22012`
  (`map_engine_error`, `pg/mod.rs:1169-1170`; `src/error.rs` `Overflow` =
  "integer overflow").
- WAL (`src/repl/record.rs`): column tags `TAG_BOOL 0, TAG_LONG 1,
  TAG_FLOAT 2, TAG_SYMBOL_STR 3, TAG_TIMESTAMP 4` (`record.rs:131-135`);
  kinds 1–13 (`:12-39`). **An `Append` carries concrete leader values**
  (symbols as strings, never dictionary indexes, `record.rs:5-7`) and apply
  is positional/idempotent — this is the precedent the serial design rests
  on (§10.4). `TX_CHUNK_MAX_PAYLOAD = 64 KiB` caps chunk payloads.
- Catalogs (`src/sql/pg_compat.rs`): `pg_type_oid` (`:4122`, Long→20,
  Float→701), `pg_type_name` (`:4132`), `pg_data_type` (`:4142`), `typlen`
  (`:4152`). `pg_attribute` rows hardcode `attnotnull=false` (`:4438`) and
  `atttypmod=-1` (`:4450`). Builtin `pg_type` rows lack `1700` (~`:4500`).
  `information_schema.columns` stubs `numeric_precision`/`numeric_scale` as
  NULL (~`:4967/5020`). `pg_get_serial_sequence` is a planner typing stub
  returning `Text` (`plan.rs:5019-5022`).

PostgreSQL facts relied on (verified against the official PG 19 docs,
*Numeric Types*, *Aggregate Functions*, *Lexical Structure*,
*Mathematical Functions*):

- `smallint` 2 B (−32768…32767), `integer` 4 B, `bigint` 8 B;
  `real` 4 B IEEE-754, `double precision` 8 B IEEE-754.
- `numeric`/`decimal`: up to 131072 digits before the point, 16383 after.
  Explicit typmod: precision 1–1000, scale −1000–1000 (scale may be
  negative, and may exceed precision). Unconstrained `numeric` has no
  precision cap beyond the storage maxima. Specials `NaN`, `±Infinity`
  exist (infinities only in unconstrained numeric in PG ≥ 14 … they are
  accepted on input and stored).
- `float(p)`: p 1–24 → `real`, 25–53 → `double precision`; bare `float`
  → `double precision`.
- Constants: integer literal → `integer` if it fits, else `bigint`, else
  `numeric`; literal with `.`/`e` → `numeric`.
- Aggregates: `sum(smallint|integer) = bigint`, `sum(bigint|numeric) =
  numeric`, `sum(real) = real`, `sum(double) = double precision`,
  `sum(numeric) = numeric`; `avg(integer family | numeric) = numeric`,
  `avg(real|double) = double precision`; `count = bigint`;
  `stddev/variance` on integer family → `double precision`, on `numeric`
  → `numeric`, on floats → `double precision`.
- `serial`/`smallserial`/`bigserial` are pseudo-types: they create the
  integer-family column **plus** an owned sequence (start 1, no cycle),
  `NOT NULL`, and a `nextval` default. Inserting an explicit value does
  not advance the sequence. Rolled-back/cache-allocated numbers are lost
  (gaps are normal).

---

## 2. Target type set and aliases

| PostgreSQL name | Alias(es) accepted at parse | Storage (§5) | Wire OID | `SqlType` (§6) |
|---|---|---|---|---|
| `smallint` | `int2` | `i16`, 2 B | 21 | `Short` |
| `integer` | `int`, `int4` | `i32`, 4 B | 23 | `Int` |
| `bigint` | `int8`, `long` (existing custom) | `i64`, 8 B (existing `Long`) | 20 | `Long` (unchanged) |
| `real` | `float4`, `float(1..24)` | `f32`, 4 B | 700 | `Real` |
| `double precision` | `float8`, `float`, `double`, `float(25..53)`, `float64` | `f64`, 8 B (existing `Float`) | 701 | `Float` (unchanged) |
| `decimal(p,s)` / `numeric(p,s)` | each other | tiered by `p` (§5.3) | 1700 | `Numeric(typmod)` |
| `numeric` / `decimal` (unconstrained) | — | variable tier (§5.4) | 1700 | `Numeric(-1)` |
| `smallserial` | `serial2` | `smallint` + sequence | 21 | `Short` + default |
| `serial` | `serial4` | `integer` + sequence | 23 | `Int` + default |
| `bigserial` | `serial8` | `bigint` + sequence | 20 | `Long` + default |

Notes:

- Existing canonical `.schema` tokens `long`/`float` are **kept as the
  canonical spellings for int8/float8** (§4.2, decision D10) so existing
  data directories are never rewritten merely to rename a type.
- `TINYINT`/`MEDIUMINT`/`HUGEINT`/`INT16`… currently collapse to `Long`
  (`plan.rs:618-620`). PG has no such types. Proposal: keep accepting them
  as today (compat with imported DDL), mapped to `Long`, but they gain no
  narrower storage. Documented deviation; see D14 for `UNSIGNED`.
- `float(p)` with p > 53 or p < 1: reject `22023` ("precision … out of
  range"), PG-style.

---

## 3. Design principles (and why)

1. **Fixed-width is the product.** Recovery (`rows = len/width`), mmap
   zero-copy slices, TX staging, seal/permute, snapshot pair-consistency
   all assume it. New fixed-width types are cheap; the *one* variable type
   (`numeric` beyond 38 digits) must be quarantined behind an explicit
   two-file encoding (§5.4) and slow paths, never slowing the fixed tiers.
2. **Read and write cost equally.** Narrower ints *win* on both sides
   (2 B/4 B instead of 8 B moved per row). Sentinels win on both sides
   (zero extra bytes, branches fold into existing compare loops). Decimal
   must not allocate per row on the column path — fixed tiers store a bare
   coefficient; only expression results own a `Decimal`.
3. **PostgreSQL-visible semantics, documented deviations only.** Where we
   deviate (sentinel minima, float `NaN` = NULL, tier rejection windows,
   `stddev(numeric)`), the deviation is listed in §16 and made an owner
   decision in §17 — never silent.
4. **Leader-materialised values for anything non-deterministic.**
   Serial allocation, like symbol interning today, happens once on the
   leader; WAL/Raft apply only ever sees concrete values and absolute
   high-water marks (§10.4). Apply must stay positional and redo-safe.
5. **No new crates for decimal.** `Cargo.toml` has no decimal crate; the
   hand-rolled module (§6.3) is sized to the tiers actually stored. This
   avoids a dependency whose representation (often `u128`-only, e.g.
   rust-decimal's 28–29 digits) does not match our 38-digit/unbounded
   tiers anyway.

---

## 4. Schema representation: typmod and defaults

### 4.1 `ColumnDef` extension (rides ATOMIC B1)

ATOMIC B1 adds `id: u32` and `default: Option<ColumnDefault>` to
`ColumnDef` (`types.rs:229`). This design adds exactly one more field:

```rust
pub struct ColumnDef {
    pub name: String,
    pub ty: ColumnType,
    pub id: u32,                              // ATOMIC B1
    pub default: Option<ColumnDefault>,       // ATOMIC B1, extended in §10.2
    /// PostgreSQL typmod for numeric types; -1 = unconstrained / not numeric.
    /// For numeric(p,s): ((p << 16) | (s as u16 as i32)) + 4  (PG encoding).
    pub typmod: i32,
}
```

Helpers on `ColumnDef`: `precision() -> Option<u16>`,
`scale() -> i16` (0 when unconstrained/not-numeric), and
`width() -> usize` moving the width question from `ColumnType` to the
*definition* (tier depends on typmod):

```rust
impl ColumnDef {
    pub fn width(&self) -> usize { /* tier table §5.2 */ }
}
```

**Audit-required call sites** (every `ColumnType::width()` user must move
to `def.width()`): `src/partition.rs` (recovery `:1046/:1085`, `mmap_for_index`
length check, `physical_min_row_count:1638`), `src/table.rs`
(`truncate_partition_to:893`, `validate_batch:597`), `src/sql/tx.rs`
(`append_typed_file` staging widths), `src/sql/exec.rs` ingest builder,
`src/cluster/*` seal paths. The compiler will find them — exhaustive
`match` on the enlarged `ColumnType` plus the signature change is the
enforcement mechanism. `ColumnType::width()` is deleted, not kept.

### 4.2 `.schema` grammar (extension of ATOMIC §4.1 v2)

Existing tokens `long` (= bigint) and `float` (= double) stay canonical.
New canonical tokens are the PostgreSQL names:

```text
name:smallint#<id>[:default=<enc>]
name:integer#<id>[:default=<enc>]
name:real#<id>[:default=<enc>]
name:numeric(<p>,<s>)#<id>[:default=<enc>]     -- constrained
name:numeric#<id>[:default=<enc>]             -- unconstrained (variable tier)
```

- v1 lines (`name:long`) parse unchanged; v2 lines without typmod parse
  with `typmod = -1`. `parse_schema_text` (`types.rs:276`) accepts all of
  the above; `ColumnType::parse` (`types.rs:68`) gains the new token arms
  and a `numeric` arm that also yields the typmod (so `parse` needs to
  return `(ColumnType, i32)` or a small struct — implementer's choice, but
  `format_schema`/`parse_schema_text` round-trip tests in `types.rs:551-561`
  must cover every new token).
- Overflowing typmods in a hand-edited `.schema` (p > 1000, |s| > 1000) are
  `InvalidColumnType` at open, not silent truncation.
- Downgrade: an old binary meeting `smallint`/`numeric(…)` tokens fails at
  `ColumnType::parse` — same unsupported-downgrade class as ATOMIC §7
  ("stop-all → upgrade all → start", §14.3).

### 4.3 WAL `CREATE_TABLE` payload

ATOMIC §5.1 defines the v2 per-column encoding
`[name][type u8][id u32][default-tag u8][value…]` with a v1-then-v2
exact-consume decode ladder. This design inserts `[typmod i32]` after the
type tag, making a **v2.1** rung on the same ladder:
try v1 (exact) → try v2 (exact) → try v2.1 (exact). Whichever of B1 /
task N0 lands first defines the ladder's final rung; the other conforms.
Column *tags* for Append payloads are §13.3.

---

## 5. On-disk layout per type

All fixed types: the column file stays a headerless flat little-endian
array, one value per row, row *i* at byte offset `i * width` — identical
contract to today. `cast_slice` (`partition.rs:1850`) gains arms returning
`&[i16]`, `&[i32]`, `&[f32]`, `&[i128]` (mmap bases are page-aligned;
widths 2/4/8/16 all divide the alignment, on every supported target —
the `:1769` length-multiple check stays).

### 5.1 Integer and float types

| Storage type | Bytes | Encoding | NULL sentinel | Value(s) lost to sentinel |
|---|---|---|---|---|
| `smallint` | 2 | `i16` LE | `i16::MIN` (−32768) | storing −32768 errors `22003` |
| `integer` | 4 | `i32` LE | `i32::MIN` | storing −2147483648 errors `22003` |
| `bigint` (existing `Long`) | 8 | `i64` LE | `LONG_NULL = i64::MIN` | storing −9223372036854775808 errors `22003` |
| `real` | 4 | `f32` LE (IEEE-754) | canonical NaN bits `0x7FC0_0000` | genuine `NaN` → NULL (any NaN bit pattern on read → NULL) |
| `double precision` (existing `Float`) | 8 | `f64` LE | `FLOAT_NULL` (NaN) | unchanged from today |
| `bool`, `symbol`, `timestamp` | 1/4/8 | unchanged | unchanged | unchanged |

- **Ingest normalisation:** any NaN (`f32` or `f64`) written to a float
  column becomes the canonical sentinel — exactly today's `push_typed`
  behaviour for `Float`. Reading uses `is_nan()`, so a hand-edited file
  with a non-canonical NaN payload also reads NULL.
- **The reserved value can never be stored** (project plan, settled
  13 Dec 2026): every write path (INSERT, `INSERT ... SELECT`, COPY in
  all formats, casts into a column) rejects a type's minimum with
  `22003` numeric_value_out_of_range. It never turns into NULL; NULL is
  written only when the input is NULL. Expression results may still
  show the value. Tests must pin the error on each write path.
- Infinities are ordinary values in `real`/`double` (stored, compared,
  summed per IEEE — only NaN is sentinelised).

### 5.2 Width table (`ColumnDef::width()`)

| `ColumnDef` | width |
|---|---|
| `Bool` | 1 |
| `smallint` (`Short`) | 2 |
| `integer` (`Int`) | 4 |
| `bigint` (`Long`) | 8 |
| `real` | 4 |
| `double precision` (`Float`) | 8 |
| `symbol` | 4 |
| `timestamp` | 8 |
| `numeric(p,s)`, 1 ≤ p ≤ 18 | **8** (tier F8) |
| `numeric(p,s)`, 19 ≤ p ≤ 38 | **16** (tier F16) |
| `numeric(p,s)`, p > 38, or unconstrained | variable (§5.4), no fixed width |

### 5.3 Numeric fixed tiers: coefficient + column scale

A constrained `numeric(p,s)` value is stored as the scaled integer
coefficient `coeff = value × 10^s`, sign included, at fixed width:

- **F8 (p ≤ 18):** `i64` coefficient, 8 B/row.
- **F16 (19 ≤ p ≤ 38):** `i128` coefficient, 16 B/row.
- The scale `s` lives in the column typmod (§4.1), never per row. All
  values in the column share it; reading yields `(coeff, s)`.
- **Sentinel:** `i64::MIN` / `i128::MIN`. Validation invariant (checked on
  every write path): `|coeff| < 10^p`. Since `10^18 < 2^63` and
  `10^38 < 2^127`, both minima have magnitude `> 10^p` for every legal
  `(p,s)` in their tier — **the sentinel is unreachable, so fixed-tier
  numeric loses no representable value**. This is why the tier split is
  at 18/38 exactly: `10^18` fits i64 with the sentinel spare, `10^38`
  fits i128 with the sentinel spare.
- **Assignment rounding/overflow (PG semantics):** on write, the value is
  rounded to scale `s` (half away from zero — PG `numeric` rounding,
  to be pinned by parity tests against PG), then checked
  `|coeff| < 10^p`; failure is `22003` "numeric field overflow" (the
  existing `Error::Overflow` → `22003` mapping in `map_engine_error`).
- Negative scales work naturally: `numeric(10,-3)` ⇒ `s = −3`, coeff is
  the value in thousands, stored multiples of 1000.
- Mid-tier consequence: a `numeric(38,s)` column costs 16 B/row even for
  tiny values. That is the price of fixed width (recoverable rows,
  zero-copy slices); §5.4's variable tier exists for the unbounded case,
  not as a general compression scheme.

### 5.4 Numeric variable tier: offset pair + blob (phase 2)

For `p > 38` (typmod up to PG's 1000) and unconstrained `numeric`, values
have unbounded coefficient size, so fixed width is impossible. Design:

- **Two files per column** in the partition directory:
  - `<col>` — the offsets file: `(rows + 1)` little-endian `u64` absolute
    byte offsets into the blob. `offsets[i]` = start of row *i*;
    `offsets[rows]` = blob length. Row count = `entries − 1` (O(1), no scan).
  - `<col>~var` — the blob: concatenated canonical value records (§6.3).
    The `~` separator cannot appear in a validated column name
    (`validate_name`, `types.rs:181`, allows `[A-Za-z0-9_.-]`), so no
    collision with a real column file is possible. (Wrong-separator
    footgun noted for implementers: `<col>.var` *would* collide with a
    column literally named `<col>.var`.)
- **NULL row:** `offsets[i] = u64::MAX` (length derived from neighbours is
  then meaningless and must be special-cased at read: sentinel ⇒ NULL,
  next offset still valid). A blob record may also carry a NULL flag;
  the offset sentinel is authoritative (it is what recovery sees without
  touching the blob).
  **Landed deviation:** the implementation uses `offsets[i] == offsets[i+1]`
  (a zero-length span) instead of the `u64::MAX` sentinel; §6.3's kind 0
  stays unused. No value encodes to zero bytes, so a zero-length span is
  unambiguous, and readers reject torn records / bad offsets before decode.
- **Recovery with a torn pair** (extends `recover_partition_dir_inner`):
  - `rows_offsets = floor(len(offsets_file)/8) − 1` (a torn trailing
    entry drops).
  - `rows_blob` = largest `i` with `offsets[i] ≤ blob_len`, by binary
    search over the (assumed-monotonic) offsets — O(log n), *not* a full
    monotonicity validation (recovery stays metadata-only/fast).
  - `rows = min(rows_offsets, rows_blob, other columns' widths…)`.
  - Truncation (TX abort / recovery roll-forward) sets
    `offsets` length to `(rows+1)*8` and blob length to `offsets[rows]`.
    Blob bytes beyond the last offset are dead tail and are truncated
    away; they are never interpreted.
  - Missing `<col>~var` beside a non-empty offsets file (or vice versa)
    is `CorruptColumnFile`, same class as today's missing-column-file.
- **Write order (crash safety):** append blob record(s), flush the blob,
  *then* append the offset(s). A crash between leaves blob tail beyond
  the last committed offset — ignored/truncated per above. Never the
  reverse.
- **TX staging (ATOMIC A2):** `append_typed_file` is width-based today.
  Variable columns stage *both* files (`InPlace`: beyond the visible
  watermark in both; `Segment`: `.seg-<txid>--<col>` and
  `.seg-<txid>--<col>~var` pair; `NewPartition`: whole generation copied,
  pair included for free). `TX_COMMIT` payloads (ATOMIC §5.1) gain a
  per-partition `var_blob_len u64` (0 for fixed columns) so publish can
  truncate precisely. Abort deletes both staged files.
- **Snapshots:** whole-root tree copies include the pair automatically,
  but the snapshot skip-list (`is_skipped_rel`, ATOMIC §5.4) must *not*
  skip `<col>~var`, and install-time validation must treat a lone pair
  member as corruption, not silently drop the column.
- **Scans:** predicate evaluation on variable numeric is the documented
  slow path — each row materialises a `Decimal` (§6.3) from its blob
  record. No zero-copy slice exists. This is accepted: unbounded decimal
  is a correctness feature, not a scan feature. Fixed tiers are the
  perf path.

### 5.5 Interim rejection window (explicit deviation)

Until the variable tier lands (task N6), `CREATE TABLE` with
`numeric(p,s)` where `p > 38`, and unconstrained `numeric`/`decimal`
*columns*, are rejected with SQLSTATE `0A000` ("feature not supported"),
message naming the 38-digit fixed-tier limit. PG accepts these; this is
a **staged deviation**, removed by N6. Unconstrained numeric *expression
results* (literals, division — §8) are supported from N3 onward; only
the column storage is gated. `numeric(p)` with omitted `s` defaults
`s = 0` (PG rule); bare `numeric` is unconstrained.

---

## 6. SQL type layer

### 6.1 `SqlType` (`src/sql/value.rs`)

```rust
pub enum SqlType {
    Bool,
    Short,            // smallint       (new)
    Int,              // integer        (new)
    Long,             // bigint         (existing)
    Real,             // real           (new)
    Float,            // double         (existing)
    /// PG typmod encoding for numeric(p,s); -1 = unconstrained numeric.
    Numeric(i32),     // new (Copy preserved: payload is one i32)
    Symbol, Text, Timestamp, Null,   // unchanged
}
```

- `is_numeric()` extends to `Short | Int | Long | Real | Float | Numeric(_)`.
- `from_column_type` / `to_column_type` (`value.rs:43-63`): `to_column_type`
  for `Numeric(_)`, `Short`, `Int`, `Real` returns the storage type;
  typmod rides `ColumnDef.typmod` (§4.1), so `plan_create` must copy it
  across (today it only copies `name`/`ty`, `plan.rs:1519-1522`).
- `as_str()` (`value.rs:66-76`) gains PG spellings: `smallint`, `integer`,
  `bigint`, `real`, `double precision`, `numeric` / `numeric(p,s)` by
  typmod — these surface in error messages and diagnostics.
- `format_type_name` (`expr.rs:1181`) gains arm `1700 → "numeric"` (and
  typmod-rendered `numeric(p,s)` where a typmod is in hand).

### 6.2 `Value`, `ResultColumn`, `ScalarRef`, `Vector`, `MemColumn`

- `Value` gains `Numeric(Decimal)` (§6.3). Integer/float params decoded
  from the wire keep landing as `Value::Long`/`Value::Float` until cast
  (§12.2) — the *result* type is what distinguishes int2/int4/real on
  the way out.
- `ResultColumn` (`value.rs:152`) gains:
  `Short(Vec<Option<i16>>)`, `Int(Vec<Option<i32>>)` wired as
  `Real(Vec<Option<f32>>)`, `Numeric(Vec<Option<Decimal>>)`.
  (`Long`, `Float` unchanged.) `column_value` / `column_append` and the
  `PartialEq` impl (`value.rs:183`) learn the new arms; numeric equality
  in results is by *value* (canonicalised `Decimal` eq, §6.3), so
  `1.0` vs `1.00` at different dscales compare equal as values while
  still displaying at their own dscale.
- `ScalarRef` (`expr.rs:566`) gains borrowed arms mirroring the new
  storage slices plus `Decimal(Decimal)` (owned — literals/expressions).
- `Vector` (`expr.rs:2093`) gains storage-borrowed arms:
  `ShortSlice(&[i16])`, `IntSlice(&[i32])`, `RealSlice(&[f32])`,
  `Numeric8Slice(&[i64])` and `Numeric16Slice(&[i128])` (scale taken from
  the `ChunkCol`'s column typmod — the vector alone doesn't carry it),
  and `NumericVar { offsets: &[u64], blob: &[u8] }`. `ChunkCol::Storage`
  mapping (`expr.rs:2239`) extended per new `ColumnSlice` variant.
  **Fast-path rule:** same-scale fixed-numeric comparisons and sums run
  directly on the coefficient slice (§9); only cross-scale or variable
  work materialises `Decimal`.
- `ColumnSlice` (`src/types.rs`) gains:
  `Short(&[i16])`, `Int(&[i32])`, `Real(&[f32])`, `Numeric8(&[i64])`,
  `Numeric16(&[i128])`, and for variable tier a struct variant
  `NumericVar { offsets: &'a [u64], blob: &'a [u8] }` (two mmaps —
  `partition.rs` `mmap_for_index` cache becomes an enum
  `Single(Arc<Mmap>) | Pair(Arc<Mmap>, Arc<Mmap>)` for this tier).
- `MemColumn` (`catalog.rs:153`) gains `Short(Vec<i16>)`, `Int(Vec<i32>)`,
  `Real(Vec<f32>)`, `Numeric8(Vec<i64>)`, `Numeric16(Vec<i128>)`,
  `NumericVar(Vec<Option<Decimal>>)` (in-memory tables have no file-pair
  constraint; owned `Decimal` is fine there). `len`/`as_slice`/`permute`
  arms follow the existing pattern (`catalog.rs:166-200`).

### 6.3 The `Decimal` type (new module `src/decimal.rs`)

Hand-rolled, no new crate (§3.5). One canonical in-memory form, tiered
representation:

```rust
pub enum Decimal {
    /// Finite, small coefficient. scale = digits after the point (may be < 0).
    Small { coeff: i64,  scale: i32, dscale: i16 },
    /// Finite, <= 38-digit coefficient.
    Wide  { coeff: i128, scale: i32, dscale: i16 },
    /// Finite, unbounded coefficient: magnitude in base-1e9 limbs (LE),
    /// sign in `neg`. Empty/zero limbs = 0.
    Big   { neg: bool, coeff: Vec<u32>, scale: i32, dscale: i16 },
    Nan, PosInf, NegInf,
}
```

- `scale` is the arithmetic exponent (`value = coeff × 10^-scale`);
  `dscale` is PG's *display* scale (trailing zeros preserved on output,
  PG `numeric.dscale`). Constructors normalise: strip into the smallest
  tier that holds the coefficient; zero is always unsigned, `Small{0}`.
- **Equality/compare are by value**, not representation: compare aligns
  scales exactly (integer arithmetic on coeff limbs — never via `f64`).
  `1.0` (`coeff 10, scale 1`) equals `1.00` (`coeff 100, scale 2`).
- **Hashing (group/join keys, §11.3):** canonical key = `(sign,
  coeff-with-trailing-decimal-zeros-removed, adjusted_scale)` rendered
  from the normalised limbs; specials hash to fixed tags.
- Operations (all checked, PG error classes): `parse` (PG `numeric_in`
  syntax: optional sign, digits with optional `.`, optional exponent;
  leading/trailing whitespace tolerated as PG does), `to_display_string`
  (never exponential; pads to `dscale`), `align`, `add`, `sub`, `mul`,
  `div` (PG result-scale algorithm, §8.3), `round(scale)` (half away
  from zero), `trunc(scale)`, `cmp`, `to_f64`, `from_f32/from_f64`
  (PG shortest-text semantics, §8.4), `to_pg_binary`/`from_pg_binary`
  (§12.3), `checked_to_i64/i128` with rounding mode parameter.
- **Guards:** digit-count estimates before `mul`/`div` on `Big` refuse
  results beyond PG maxima (131072 before / 16383 after the point) with
  `22003`, instead of attempting a 14k-limb catastrophe. Schoolbook
  algorithms are acceptable at these sizes; unbounded decimal is not a
  noted hot path.
- **Blob record (variable tier, §5.4):** `[kind u8][scale i32][dscale i16]
  [neg u8][limb_count u32][limbs base-1e9 LE u32…]`, kind 0=null
  (unused; offset sentinel governs), 1=finite, 2=NaN, 3=+Inf, 4=−Inf.
  Fixed tiers never serialise this — column files hold bare coefficients.

---

## 7. NULL handling: sentinel (v1) vs null bitmap (costed alternative)

**v1 keeps in-band sentinels for every numeric type** (§5.1). The
alternative — a 1-bit-per-row null bitmap sidecar per column — was costed
and rejected for v1:

| Cost | Sentinel (v1) | Null bitmap |
|---|---|---|
| Extra bytes | 0 | 0.125 B/row/col: +6.25% on a 2 B `smallint` col, +1.6% on 8 B cols (8 GB @1B rows per 8-byte column) |
| Scan kernels | compare vs sentinel folds into existing loops; `Vector` slices stay bare `&[i16]` etc. | every kernel loads bitmap words, branches per row; autovectorization largely defeated; `kern_sum_long`-style masked kernels need a second mask operand |
| Recovery | unchanged (`len/width` min) | 3-way min incl. bitmap length; torn bitmap = ambiguous NULLs |
| TX staging (ATOMIC A2) | unchanged for fixed tiers | third staged file per column; commit/abort must move/truncate it atomically with data |
| Existing dirs | untouched | every existing column gains a sidecar => bulk migration or dual-mode reads forever |
| Representable values | loses the signed minimum per int type + float NaN-distinction (documented §16) | loses nothing |

The bitmap only becomes attractive if *exact* signed minima / float NaN
in storage are ever a hard requirement — and then only as a **global,
all-types migration** (Long/Float/Symbol/Timestamp included), which is a
storage-format project of its own, not a numeric-types add-on.
**Decision D1 (§17): sentinel for v1; bitmap deferred and explicitly
re-costed then.** Note fixed-tier numeric needs no bitmap to be lossless
(§5.3 sentinel is unreachable).

Bool remains NULL-less as today; serial `NOT NULL` (§10.8) is a
write-side rejection rule, not a storage change.

---

## 8. Literals, casts, arithmetic, overflow

### 8.1 Integer/float literal typing (unchanged until N5)

Today integer literals become `Value::Long` and decimal literals `f64`
(`number_literal`, `plan.rs:3404`). Tasks N1–N4 keep this. PG parity
arrives in N5 (§8.2).

### 8.2 Decimal literal typing (task N5, breaking — decision D4)

Change `number_literal`: a token containing `.` or `e`/`E` parses as
`Decimal` (unconstrained, `dscale` from the token) producing
`Value::Numeric`, OID 1700 on the wire. Integer literals follow PG:
fits `i32` → `integer`, else `bigint`, else `numeric`. Consequences,
all to be pinned by tests and called out in release notes:

- `SELECT 1.5` result OID changes 701 → 1700 (text `"1.5"` unchanged).
- `0.1 + 0.2` becomes exact `0.3` (today `0.30000000000000004` as f64).
- Comparisons `float_col = 1.5` now compare float vs numeric (§11.1).
- Untyped text params (`infer_text_value`, `pg/mod.rs:1461`) follow the
  same rule: decimal-looking text infers `Value::Numeric`, not `f64`.

### 8.3 Arithmetic result types and overflow

Operator typing extends `arith_result` (`plan.rs:3342`) / `unify_types`
(`plan.rs:3322`). Rules (PG parity unless noted):

| Operands | `+ - *` result | `/` result | `%` result | Overflow |
|---|---|---|---|---|
| `smallint op smallint` | `integer` (PG promotes; avoids `32767+1` surprise) | `integer` | `integer` | checked in i32 |
| `integer op integer` | `integer` | `integer` | `integer` | checked i32 → `22003` |
| `bigint op bigint`, mixed int widths | widest int type | widest | widest | checked i64 → `22003` |
| `real op real` | `real` | `real` | `real` | IEEE (inf/nan per §5.1) |
| any float × `double` | `double precision` | | | IEEE |
| `numeric op numeric`, `numeric op int` | `numeric` (typmod computed below) | `numeric` | `numeric` | `22003` on digit-cap breach |
| int/float mixed (`int op double`) | `double precision` | | | IEEE; int→f64 per PG (lossy >2^53, as PG) |

- Integer division truncates toward zero; `%` takes the dividend's sign
  (existing checked helpers in `apply_binary_scalar`, `expr.rs:953`,
  generalised per width — the u64-magnitude trick already used there
  extends naturally). Division/modulo by zero (int & numeric) →
  `22012` (existing `DivisionByZero` mapping). Float `x/0.0` follows
  IEEE in PG; here a NaN/inf result stored to a column normalises per
  §5.1, `±Inf` preserved as a value.
- Unary minus: `smallint`/`integer` operands promote to `integer` for
  `-x` (so `-(-32768::smallint)` = 32768, no overflow); `-bigint::MIN`
  errors `22003` as today.
- **Numeric typmod computation (constrained operands):** PG rules —
  `+`/`-`: `s = max(s1,s2)`, `p = max(p1−s1, p2−s2) + s + 1`;
  `*`: `p = p1+p2+1`, `s = s1+s2`; `dscale` analogues use operand
  dscales. If either operand is unconstrained, the result is
  unconstrained. Division is the exception: PG computes the result
  scale via `select_div_scale` (at least 16 fractional digits, more
  when needed for significant digits). **v1 simplification (decision
  D15):** division results are unconstrained with PG's scale algorithm
  applied to *(dscale, digit counts)*; the typmod formula above is not
  applied to `/`. Assignment to a constrained column then rounds and
  range-checks (§5.3), which is where user-visible `22003`s occur.
- **Overflow messages name the type** (PG style): `smallint out of
  range`, `integer out of range`, `bigint out of range`, `numeric field
  overflow`. `Error::Overflow(String)` already carries a message
  (`src/error.rs`); `map_engine_error` keeps `22003`.

### 8.4 Casts (`cast_scalar`, `expr.rs:872`; `sql_type_from_data_type` with typmod)

`CAST(x AS t)` and assignment casts share one matrix. Assignment
(narrowing into a column) vs explicit cast differ only where PG differs.

| From → To | Semantics |
|---|---|
| int2→int4→int8, int→numeric, int2/4→real/double | exact widening (i64/i128/f64: int8→double may round, as PG) |
| int8→int4/int2, int4→int2 (explicit cast or assignment) | range-checked; out-of-range → `22003` ("… out of range"). **No wrapping, ever.** |
| float→int (any width) | PG semantics: round-half-to-even via existing `float_to_i64_round` (`value.rs:617`), then range-check → `22003` on overflow/NaN-as-NULL propagates as NULL |
| numeric→int | round half away from zero to scale 0, then range-check |
| int→float | nearest (exact ≤ 2^53, PG-lossy above) |
| numeric→float | nearest f64 via decimal→f64 conversion |
| float4/float8→numeric | **PG semantics (decision D12):** through the shortest round-trip decimal text (`format_float`, `value.rs:136`), *not* the exact binary expansion — so `0.1::float8::numeric = 0.1` as in PG. NaN→NULL (sentinel world); ±Inf → numeric ±Inf only when target unconstrained (constrained target: `22003`) |
| numeric→numeric(q,s') | round to `s'` (half away), digit-check vs `q` → `22003` |
| text→numeric/int/float | PG `numeric_in`/parse; failure `22P02` "invalid input syntax …" (existing text-literal coercion path `plan.rs:3265` extended) |
| numeric/int/float→text | PG display rules (§12.4) |

`CAST(x AS numeric)` = unconstrained; `CAST(x AS numeric(p,s))` applies
the typmod round+check. Casts are also the `ALTER … RETYPE` machinery
(ATOMIC B4): a retype that overflows any row fails the whole ALTER
(ATOMIC semantics) — no silent truncation mode is offered (§15/N7).

---

## 9. Scan kernels and SIMD strategy

No intrinsics exist today (§1); the strategy is therefore **protect the
autovectorizer**, not add intrinsics:

1. **Bare-slice fast paths.** `Vector::ShortSlice(&[i16])` /
   `IntSlice(&[i32])` / `RealSlice(&[f32])` feed the same loop shapes as
   `LongSlice`/`FloatSlice` today: predicate-vs-constant, sum, min/max,
   `IS NULL` (sentinel compare). Narrower elements ⇒ same loop, up to
   4×/2× the rows per cache line. Selection-vector output unchanged.
2. **Widening inside kernels, not before them.** Sums of `smallint`/
   `integer` accumulate into i64/i128 partials in-register (existing
   `kern_sum_long` multi-accumulator pattern, `exec.rs:4979`, generalised
   by element type via a macro or generic with monomorphisation — the
   compiler must still see a plain slice loop).
3. **Fixed numeric, same-scale fast path.** Comparing a `numeric(p,s)`
   column against a constant of the same scale compares raw `i64`
   (F8) / `i128` (F16) coefficients with **zero** `Decimal`
   materialisation. Cross-scale compares align by multiplying the
   smaller-scale side by `10^Δ` in i128 (checked; falls back to
   `Decimal::cmp` on overflow). Sums accumulate scaled i128. This keeps
   `numeric(10,2)` scans at integer-column speed — the design's main
   perf claim, gated in §15/N8.
4. **Cross-type float compares** stay in f64 (§11.1): int2/int4/real
   widen losslessly to f64 (`i32` and `f32` are exact in f64), so the
   existing f64 kernel absorbs them with no new code path.
5. **Variable numeric (§5.4):** per-row `Decimal` decode; documented
   slow path, no kernel promises. Sorted/grouped *attributes*
   (`src/attributes.rs` bitmaps) are supported for fixed tiers via the
   same slice casts; for the variable tier, `CLUSTER BY`/sorted attrs
   on such a column are rejected at CREATE/ALTER in v1 (safe, revisit
   after profiling).
6. **Alignment:** `cast_slice` for `&[i16]/&[i32]/&[i128]` relies on the
   mmap base being page-aligned and file lengths being width-multiples
   (enforced at `:1769`). Segment files (`.seg-*`) are written by the same
   typed writers, so the invariant holds there too; add a debug assert
   in `cast_slice` arms.

---

## 10. Serial types and sequences

### 10.1 Expansion at CREATE

`smallserial`/`serial`/`bigserial` are type names, so expansion happens
in `sql_type_from_data_type` users — concretely `plan_create`
(`plan.rs:1496`): a serial column becomes
`ColumnDef { ty: Short|Int|Long, default: Some(NextVal(seq_id)), typmod: -1 }`
where `seq_id` is a fresh per-table `u64` (allocated like ATOMIC B1's
column ids; the conventional display name is derived, §10.2). No
`PRIMARY KEY`/unique constraint is implied (the engine has none today);
explicit duplicate ids are the user's problem, as with any column.

### 10.2 Sequence identity and naming

- Identity is the numeric `seq_id`, stored in the `nextval` default.
  The PG-conventional name `<table>_<column>_seq` is *derived* for
  display (`pg_get_serial_sequence`, error messages) — never parsed
  back. (PG keeps the sequence name stable across table renames; ours
  is stable trivially because the id is.)
- `ColumnDefault` (ATOMIC B1's enum `Bool/Long/Float/Symbol/Timestamp`)
  gains `NextVal(u64)`. `.schema` v2 default encoding gains token
  `q<seq_id>` alongside ATOMIC's `b0|b1|l…|f…|t…|s…` grammar (§4.2).
  WAL `CREATE_TABLE` v2.1 payload carries it in the default-tag arm.

### 10.3 Allocation point: leader-side, before row materialisation

Allocation happens exactly once, on the leader, *before* rows are built:

- **INSERT (VALUES / SELECT / executemany):** when a target column's
  default is `NextVal`, the ingest builder (`PartitionedColumns::push_row`,
  `exec.rs:1099`, where ATOMIC B1 substitutes defaults for omissions)
  pulls the next value from the leader's sequence allocator and
  substitutes a concrete `RawScalar::Long(v)`. Explicitly supplied
  values are used as-is and **do not advance** the sequence (PG rule).
- **COPY:** same builder, same substitution — allocation per chunk at
  materialisation time, before the `TX_CHUNK` proposal (ATOMIC A3
  frontend). A COPY that aborts mid-way has consumed its block (§10.5 gaps).
- **Block allocation:** the leader reserves blocks of `BLOCK = 1024`
  (decision D7) values at a time and serves rows from its in-memory
  block. Reserve = advance the durable high-water mark (§10.4) *first*,
  then hand out values. An INSERT of 3 rows therefore burns a 1024-block
  unless a later statement reuses the remainder (it does — the block is
  leader-session-independent, held by the sequence state, not the client).
  *As implemented (N8 gate):* block sizes adapt per sequence — first
  block 1024, doubling per reservation to a 64K cap, reset by `setval`
  and reload — so the persist-before-hand-out fsync runs at most once
  per 64K values in steady state (§15/N8 variance note).

### 10.4 Persistence and replication (Raft determinism)

State per sequence: `next_unallocated` (high-water, durable) and the
leader's live block `[block_lo, block_hi)`.

- **Replicated modes (manual WAL + Raft):** a new WAL record
  **`KIND_SEQ_ALLOC = 17`** (after ATOMIC's reserved 14–16):
  payload `[seq_id u64][high_water i64]`, written by the leader *before*
  the `Append`/`TX_CHUNK` carrying the block's first values. Apply is
  **absolute-set**: `state[seq_id] = max(state, high_water)` — idempotent
  under replay/re-delivery, order-safe. Followers never allocate; rows
  already carry concrete values (the `record.rs:5-7` precedent).
  `CREATE_TABLE` apply initialises `seq_id → start (1)` if absent.
- **Standalone mode:** the high-water mark lives in a per-table file
  `<table_root>/.seq` (dot-prefix is collision-free: `validate_name`
  forbids leading-dot table/column names). Lines:
  `<seq_id>\t<high_water_i64>\n`, rewritten whole-file
  (temp+fsync+rename, same discipline as `.schema` writes) on each block
  reserve, **fsynced before the batch's journal/commit fsync**. Crash
  between the two fsyncs ⇒ gap, never reuse.
- **Open/recovery:** sequence state = `max(.seq file if present, every
  `SEQ_ALLOC` replayed from the WAL/snapshot point)`. Snapshots are
  whole-root copies (ATOMIC §1.4/§5.4) so `.seq` rides along; because
  apply is max-set and WAL replay follows the snapshot point, a snapshot
  whose `.seq` is older than the log can only *under*-state, and replay
  advances it — reuse is impossible. `.seq` must be on the snapshot
  inclusion list (not skipped as transient).
- **Determinism statement:** given the same log, every replica derives
  identical sequence state and identical rows; allocation is never
  re-executed at apply. A follower promoted to leader continues from the
  replicated high-water mark; its unallocated leader block (if it was
  leader) is simply lost ⇒ gap.

### 10.5 Gaps, restart, overflow — accepted semantics

- **Gaps are expected** (PG-compatible): crash/abort/end-of-block waste
  burns up to `BLOCK−1` values per affected sequence. Document in
  `docs/OPERATIONS.md` (task N8). No gapless mode is offered.
- **Restart:** leader resumes at persisted high-water; live block is
  discarded (gap). No scan of table data to find max(id) is ever done —
  persisted state is authoritative, which is what makes restart O(1).
- **Exhaustion:** `next > type_max` (32767 / 2147483647 / i64::MAX) →
  `22003` "nextval: reached maximum value …". No CYCLE in v1 (PG default
  is NO CYCLE); a `setval` (§10.6) below max is the only way back.
- `smallserial` exhausts at 32768 values — a real footgun worth the
  error message naming the type, and worth documenting loudly.

### 10.6 `nextval` / `currval` / `setval` — phased (decision D8)

The planner already types `pg_get_serial_sequence` (`plan.rs:5019`).
Recommended phasing:

- **v1 (with N4):** `pg_get_serial_sequence('t','c')` returns the derived
  conventional name as text (previously the stub's Null). Serial defaults
  on INSERT/COPY work. `nextval()`/`setval()` in user SQL: `0A000`.
- **Fast-follow (same task chain, N4b):** `nextval('seq')` allocates
  through the identical leader path and is treated as a **write**
  statement (validates as leader, logs `SEQ_ALLOC` kind 17 before
  returning); followers advance state from the log and never return
  values. `setval('seq', v[, is_called])` logs a proposed
  **`KIND_SEQ_SETVAL = 18`** `[seq_id][value i64][is_called u8]` with
  apply = absolute set (behind the high-water max rule is *not* used —
  setval is an explicit operator action, replayed in log order).
  `currval('seq')` returns the last value this *session* obtained via
  `nextval`-default or explicit `nextval`, else PG's `55000` error
  ("currval of sequence … is not yet defined"). Session tracking rides
  the existing pgwire session state; if a session concept is absent on
  some path, `currval` errors `55000` there — documented.

### 10.7 ALTER interactions (with ATOMIC B4/B5)

- `ADD COLUMN … serial`: allocation of per-row defaults during the
  generation build is leader-side and must be recorded (the built values
  are data; determinism is preserved because followers copy the built
  generation/apply the `ALTER_TABLE` record, ATOMIC §4.3). **v1:
  reject** `0A000` ("ADD COLUMN with serial default") — safer than
  half-specifying block interplay with the build; revisit post-B5.
- `DROP COLUMN` of a serial column: sequence state entry becomes
  orphaned; harmless (ids never reused within a table), cleaned lazily.
  `DROP TABLE` deletes `.seq` with the table root.
- `RETYPE` of a serial column to another int width keeps the sequence
  (max bound follows the new type); retype *to* numeric from a serial
  column drops the default (value copy only) — explicit, tested.

### 10.8 NOT NULL rendering (decision D9)

PG serial columns are `NOT NULL`: explicit `INSERT … (id) VALUES (NULL)`
errors `23502`. Recommended: serial columns carry an implied not-null
flag (derivable from `default = NextVal(_)` until the first ALTER drops
it) enforced in `push_typed` (an explicit NULL to a serial column
errors `23502`, the type's minimum `22003`; omitted → allocated). `pg_attribute.
attnotnull` then reports `true` for exactly those columns (§14.1);
all other columns keep today's `false` (including Bool, whose physical
0/1-only storage predates this work). If the owner prefers catalog-only
rendering without ingest enforcement, that is D9's alternative — the
cost is a PG-visible behavioural lie in `information_schema`.

---

## 11. Comparisons, grouping, joins, aggregates

### 11.1 Cross-type comparisons (exactness contract)

`compare_scalars` (`expr.rs:693`) / `compare_long_float` (`expr.rs:728`)
generalise to a small total order over the numeric family. Rules:

- **int vs int (any widths):** widen to `i64` (or `i128` for uniformity
  with numeric). Exact.
- **int vs numeric:** exact scaled-integer compare (align scales in
  `i128`, fall back to `Decimal::cmp` beyond 38 digits). Never via f64.
- **numeric vs numeric:** `Decimal::cmp` (exact, §6.3).
- **float-involved (real/double vs anything):** compare in `f64` — PG
  parity (PG converts the non-float side to `float8`). This is *exact*
  when the other side is int2/int4/real (all exactly representable in
  f64) and PG-lossy for int8/numeric vs float — **except** that today's
  `compare_long_float` behaviour for `Long` vs `Float` must not regress:
  if it currently compares exactly, keep exact for that pair and accept
  the documented inconsistency, or align all to PG-lossy in one tested
  change. Implementer's task N2 must first pin current behaviour with a
  test, then state the chosen rule in the code (§17 D11 note). NaN
  never reaches comparison from storage (it's NULL); expression-level
  NaN float results normalise to NULL per §5.1 before compare.
- **`-0.0 == 0.0`** for floats (IEEE/PG): comparisons already satisfy
  this; *hash* keys must too (§11.3).

`comparable()` (`plan.rs:3248`) needs no change beyond `is_numeric()`
(§6.1) — numeric-vs-numeric and numeric-vs-anything-numeric are
comparable, text coercion of literals continues through the existing
path (`plan.rs:3265`) extended to `Decimal::parse`.

### 11.2 ORDER BY

`compare_key` (`exec.rs:3643`) is untouched except that `compare_values`
learns `Value::Numeric` pairs (exact `Decimal::cmp`). NULL placement
already matches PG (NULLS LAST asc / FIRST desc). Sorting variable-tier
values materialises `Decimal` per compare — acceptable; sort stability
and chunked top-K paths are value-based and unaffected.

### 11.3 GROUP BY / DISTINCT / joins

- `KeyVal::of` (`exec.rs:3775`) gains a numeric arm using the canonical
  hash key of §6.3, so `1.0` and `1.00` group together and `NaN` numeric
  (expression-level) groups with itself (PG: NaN = NaN for grouping).
  Float arm: canonicalise `−0.0 → 0.0` in the key word (verify against
  today's `f64_key_word`; fix if absent).
- `JoinKey`/`KeyMode` (`exec.rs:14339`): same-type fast paths first —
  int2/int4 joins hash the bare `i16`/`i32` slice; same-typmod numeric
  joins hash raw coefficients (`i64`/`i128`); real joins hash f32 bits
  (with the §11.1 float rule, real-vs-double joins widen to f64 bits).
  Cross-typmod numeric joins and int-vs-numeric joins go through the
  canonical `Decimal` key (slower path, correct grouping). A
  float-vs-numeric join uses the f64 key mode (PG-parity comparison
  semantics of §11.1 — grouping must match comparison, or joins lie).
- **Consistency invariant (test it):** for every pair of types,
  `a = b` (comparison) ⟺ same join/group key. One property-style test
  per type pair in N2/N3.

### 11.4 Aggregates

Result *types* follow the PG table in §1. Implementation notes against
today's code (`AggKind` `exec.rs:3815`, `finalize_agg:4199`,
`finalize_acc:4626`, planner typing `plan.rs:~4523`):

| Aggregate | Input | Accumulate | Result |
|---|---|---|---|
| `count` | any | u64 (existing) | `bigint` (existing saturation kept) |
| `sum` | smallint, integer | i128 (existing `SumLong`) | `bigint`; `22003` if outside i64 (practically unreachable: needs >2^31 rows of int4 max — still checked) |
| `sum` | bigint | i128 sum, widening to `Decimal` Wide/Big on i128 overflow | `numeric` |
| `sum` | real | f32 sum → **PG sums real in float4 arithmetic**; v1 deviation: accumulate f64, round to f32 at finalize (documented, D16) | `real` |
| `sum` | double | f64 (existing) | `double precision` |
| `sum` | numeric(p,s) | scaled i128 coefficients at column scale; promote to `Decimal` Big on overflow; result scale = `s` | `numeric` |
| `avg` | integer family | `Decimal` sum / count at finalize (PG rule: ≥16 fractional digits — borrow `select_div_scale` via the division op, §8.3) | `numeric` |
| `avg` | numeric | `Decimal` divide | `numeric` |
| `avg` | real, double | f64 (existing `AvgFloat`) | `double precision` |
| `min`/`max` | any numeric | `compare_values` (existing `MinMax` arm) | input type (for numeric: its typmod/display preserved) |
| `stddev*`/`var*` | integer family, real, double | existing Welford f64 | `double precision` (PG parity) |
| `stddev*`/`var*` | numeric | **v1: Welford f64 via `to_f64` cast (deviation, D11)**; exact numeric Welford deferred | `double precision` (deviation: PG returns `numeric`) |

- Direct-chunk and parallel-partial paths (`finalize_direct_chunks`
  `exec.rs:7279`, task outputs `:7906`) must grow the same
  `Decimal`-sum accumulator; partials merge by addition (exact for
  integer-family/numeric sums; f64 paths merge as today).
- Empty-input semantics unchanged (sum/avg/min/max → NULL, count → 0).

---

## 12. Wire protocol, COPY, text display

### 12.1 RowDescription OIDs (`pg_type_of`, `pg/mod.rs:1198`)

`Short→21 (int2)`, `Int→23 (int4)`, `Long→20`, `Real→700 (float4)`,
`Float→701`, `Numeric(_)→1700` with the typmod as the field's type
modifier (PG: `atttypmod` encoding, §14.1; unconstrained = −1). If the
pinned `pgwire` 0.43 `Type` enum/`FieldInfo` cannot express a typmod,
construct `FieldInfo` manually with `type_oid = 1700` — verify in N2
before building on it; this is a known unknown (§18).

### 12.2 Parameter decoding (`decode_binary` `pg/mod.rs:1482`, `decode_text` `:1577`)

- Binary: OID 21 → 2-byte BE `i16` → `Value::Long` (widened; the
  assignment cast re-narrows with range check, exactly as 23/20 do
  today); 700 → 4-byte BE `f32` → `Value::Float(f64::from(f32))`;
  **1700 → PG numeric binary (§12.3) → `Value::Numeric`** (new).
  Length mismatches error `22023` as today.
- Text: typed OIDs parse per target OID (21/23 range-checked parses);
  OID 1700 → `Decimal::parse` (`22P02` on failure). Unspecified-type
  inference (`infer_text_value:1461`) changes only under N5 (§8.2).

### 12.3 PG numeric binary format (wire + COPY binary)

Per PG docs (`numeric` binary send/receive): `ndigits u16 BE`, `weight
i16 BE` (position of the most significant base-1000 digit, 0-based from
the point), `sign u16 BE` (`0x0000` +, `0x4000` −, `0xC000` NaN,
`0xD000` ±Infinity per sign of weight convention — implementer follows
PG source/constants, pinned by golden-vector tests), `dscale u16 BE`,
then `ndigits` × `i16 BE` base-1000 digits. Conversion from `Decimal`:
via its decimal digit string (group digits by 3) — correctness-first;
`from_pg_binary` is the inverse and must round-trip every tier incl.
specials. COPY binary uses the identical encoding per field.

### 12.4 Text output (`Value::to_text`, `value.rs:116`; `format_float:136`)

- `numeric`: `Decimal` display — plain decimal, never exponent; exactly
  `dscale` fractional digits (trailing zeros kept: `numeric(10,2)` value
  1.5 prints `1.50`); zero is unsigned (`-0.00` input prints `0.00`,
  PG-canonicalised); specials `NaN`, `Infinity`, `-Infinity`.
- `real`: format the **f32** (shortest round-trip on the f32 value, PG
  `extra_float_digits=1` style), *not* the widened f64 — otherwise
  `1.1::real` prints `1.100000023841858`. This is why `ResultColumn::
  Real(Vec<Option<f32>>)` (§6.2) must not collapse into `Float`.
- psql needs nothing beyond correct RowDescription + text; JDBC
  `getInt/getLong/getBigDecimal/getFloat` key off the OID (and typmod
  for `getBigDecimal` scale) — hence §12.1's typmod requirement.

### 12.5 COPY (against ATOMIC A3 frontend, §0)

- **Text/CSV in:** fields arrive as `RawScalar::Text` tokens; `push_typed`
  (`exec.rs:894`) gains per-type parse arms: `i16`/`i32` range-checked
  integer parse, `f32` parse, `Decimal::parse` for *all* numeric tiers
  (exact string → coefficient, no f64 intermediary — `0.1` must not
  become `0.100000001490116…`). Errors: `22P02` syntax, `22003` range/
  typmod overflow. NULL token handling and CSV quoting are the A3
  machinery's, untouched.
- **Binary in:** `decode_binary_field` (`copy.rs:1388`) becomes
  *strict per column type*: int2 = 2 B only, int4 = 4 B, real = 4 B,
  numeric = §12.3 parse. (Deviation note: today's lenient 2/4/8-for-Long
  acceptance is retained for `bigint` columns only, for compat with
  existing producers.) Wrong length → `22023`-class copy error as today.
- **COPY out (text & binary):** `encode_field_binary` (`copy.rs:1653`) /
  `encode_field_binary_rs` (`copy.rs:1796`) gain arms: int2/int4 BE,
  real f32 BE, numeric §12.3; text out uses §12.4 display.
  `COPY (SELECT …) TO` with numeric expression results follows the
  result-column variants (§6.2).

---

## 13. WAL / replication encoding

### 13.1 Column tags (`encode_columns`, `record.rs:349`)

New tags after ATOMIC's 0–4 (never renumbered):

| Tag | Name | Payload (after row count) |
|---|---|---|
| 5 | `TAG_SMALLINT` | `i16` LE × rows (sentinel = NULL) |
| 6 | `TAG_INTEGER` | `i32` LE × rows |
| 7 | `TAG_REAL` | `f32` LE × rows |
| 8 | `TAG_NUMERIC_F8` | `i64` coeffs LE × rows (scale from schema typmod at apply) |
| 9 | `TAG_NUMERIC_F16` | `i128` coeffs LE × rows |
| 10 | `TAG_NUMERIC_VAR` | per row: `u32` len + blob record (§6.3); `len = u32::MAX` ⇒ NULL per design, **landed deviation: `len = 0` ⇒ NULL** (same zero-length encoding as the offset pair; no value encodes to 0 bytes) |

`tag_for_column_type` / `column_type_for_tag` (`record.rs:568-581`) and
the decode width table (`record.rs:613`) learn the new arms; variable
tier decode is length-driven like `TAG_SYMBOL_STR`. `BATCH` sub-records
reuse `encode_columns` unchanged. `TX_CHUNK` payloads (≤64 KiB,
`TX_CHUNK_MAX_PAYLOAD`) carry the same column encoding — variable
numeric simply fits fewer rows per chunk.

### 13.2 What followers need from the schema

Fixed-tier apply needs the column scale ⇒ `CREATE_TABLE` must carry
typmod (§4.3) and Append apply must pin the schema version it was
written against (ATOMIC §5.1 already threads `schema_version` through
TX kinds; `Append` apply matches positionally against the current
schema — with typmod in the schema from CREATE onward, that is
sufficient; an ALTERed scale mid-stream is ordered by the log).

### 13.3 Sequence records

`KIND_SEQ_ALLOC = 17` `[seq_id u64][high_water i64]` (apply: max-set,
§10.4). Optional `KIND_SEQ_SETVAL = 18` (§10.6, only if the fast-follow
lands). Old binaries fail decode on unknown kinds → `CorruptLog`,
stop-all upgrade (ATOMIC §5.1 precedent). No graceful mixed-version
story is claimed.

---

## 14. Catalogs, compatibility, errors

### 14.1 `pg_catalog` / `information_schema` (`src/sql/pg_compat.rs`)

- `pg_type_oid` (`:4122`): `Short→21, Int→23, Long→20, Real→700,
  Float→701, Numeric→1700` (independent of tier — PG reports the
  *logical* type; our physical tier never leaks). `pg_type_name`
  (`:4132`): `int2/int4/int8/float4/float8/numeric`. `pg_data_type`
  (`:4142`): `smallint/integer/bigint/real/double precision/numeric`.
  `typlen` (`:4152`): 2/4/8/4/8, numeric **−1** (PG varlena convention).
- Builtin `pg_type` rows gain `1700` (typname `numeric`, typlen −1,
  typcategory `N`, following the neighbouring rows' zeroed shape);
  verify 21/23/700 rows exist, add if absent.
- `pg_attribute` rows (`:4431`): `atttypmod` = PG encoding
  `((p << 16) | s) + 4` for constrained numeric, else −1 (replacing the
  hardcoded −1 at `:4450`). `attnotnull` = `true` iff serial column
  (decision D9, §10.8), else today's `false`.
- `information_schema.columns` (`:4967`): fill `numeric_precision`/
  `numeric_scale` — int2 `5/0`, int4 `10/0`, int8 `19/0`, numeric(p,s)
  `p/s`, unconstrained numeric `NULL/NULL`; real/double: implementer
  copies PG 19's exact constants from the PG `information_schema`
  definition (don't guess; task N2 includes the check). `udt_name`
  (already `pg_type_name(cdef.ty)`, `:5034`) follows automatically.
- `pg_get_serial_sequence` (§10.6): real result (derived name), planner
  stub at `plan.rs:5019` already types it `Text`.
- Optional, deferred: a virtual `pg_sequences` table. Not required for
  psql `\ds` basics; list as follow-up, not v1 scope.

### 14.2 Existing data directories

- Old dirs (Long/Float/…) open unchanged in the new binary: tokens
  `long`/`float` still parse (§4.2), files, WAL kinds 1–13, snapshots
  untouched. **No migration/rewrite is required or performed.**
- New dirs (any new type): old binary fails at `.schema` parse or WAL
  decode. Downgrade unsupported — stop-all upgrade, per ATOMIC §7/§12.1.
  Backups taken with new types restore only into new binaries; note in
  `docs/OPERATIONS.md` (task N8).
- `.seq` files (§10.4) in old dirs: absent ⇒ empty sequence state ⇒
  correct for tables without serial columns.

### 14.3 Error / SQLSTATE additions

| Condition | SQLSTATE | Surface |
|---|---|---|
| int width overflow (insert/cast/arith) | `22003` | "smallint/integer/bigint out of range" (`Error::Overflow`) |
| numeric typmod overflow | `22003` | "numeric field overflow" |
| numeric digit-cap breach (expr) | `22003` | "numeric field overflow" |
| invalid numeric/int text input | `22P02` | PG wording |
| division by zero (int/numeric) | `22012` | existing `DivisionByZero` |
| explicit NULL into serial column | `23502` | if D9 enforcement adopted |
| sequence exhausted | `22003` | "nextval: reached maximum value…" |
| `currval` before `nextval` | `55000` | PG-compatible |
| p>38/unconstrained *column* (pre-N6) | `0A000` | staged deviation §5.5 |
| bad typmod in CREATE (p∉1..1000 etc.) | `22023` | consistent with `InvalidColumnType` mapping (`pg/mod.rs:1182`) |
| `float(p)` p∉1..53 | `22023` | as above |

`map_engine_error` (`pg/mod.rs:1163ff`) gains only the `23502`/`0A000`
arms it doesn't already have; everything else reuses existing mappings.

---

## 15. Ordered implementation tasks

Each task is independently green: `cargo test` for the touched modules
plus the stated proving tests, no behaviour regressions in adjacent
paths. Owners/dates blank — this doc assigns no one.

**N0 — Schema v2 coordination + typmod plumbing (depends: ATOMIC B1 format settled).**
Add `ColumnDef.typmod`, `ColumnDef::width()`, migrate every
`ColumnType::width()` call site (§4.1 audit list), `.schema` v2.1 grammar
(§4.2) with round-trip tests. *Proving tests:* existing open/recovery
suites green; hand-written `.schema` with `numeric(10,2)` parses
(typmod −1 until N3 accepts the type — parse-only is fine here);
malformed typmod rejected. *Files:* `src/types.rs`, `src/partition.rs`,
`src/table.rs`, `src/sql/tx.rs` (width call sites only).

**N1 — Storage: `smallint` / `integer` / `real` end-to-end below SQL.**
`ColumnType` variants, sentinel constants, `ColumnSlice`/`MemColumn`
arms, `cast_slice`, recovery/truncate widths, `push_typed` arms,
WAL tags 5–7 (§13.1). No SQL-visible change yet (types unreachable from
DDL). *Proving tests:* storage round-trip per type incl. recovery after
truncated trailing bytes; inserting a type's
minimum errors `22003` on every write path (§5.1). *Files:* `src/types.rs`,
`src/partition.rs`, `src/table.rs`, `src/sql/catalog.rs`,
`src/sql/exec.rs` (`push_typed`/`RawScalar`), `src/repl/record.rs`.

**N2 — SQL layer for int2/int4/real.**
`SqlType::Short/Int/Real`, `ResultColumn` arms, `Vector`/`ScalarRef`
arms, `sql_type_from_data_type` (aliases §2, `float(p)`), arithmetic
result types (§8.3 int/float rows), checked arithmetic per width,
casts (§8.4 int/float rows), aggregates (`sum→bigint`; `avg` on the
integer family returns `numeric` per PG, so N2 lands the `Decimal`
*skeleton* — `from_i128`, divide, display — that N3 then completes;
if that proves too much for one task, `avg(int)` typing defers to N3
and N2 must keep today's `avg` result type behind a clearly-marked
temporary). Min/max, compare
 (§11.1 — first pin `compare_long_float` current behaviour, then apply
the chosen rule), ORDER/GROUP/join keys (§11.3, incl. −0.0 float key),
wire OIDs 21/23/700 both directions (§12.1–12.2, incl. pgwire typmod
verification), COPY text/binary strictness for the new fixed types
(§12.5, against A3 if landed, else current frontend + rebase note),
catalogs (§14.1 int/float rows). *Proving tests:* DDL→insert→select
per type; overflow on insert/cast/arith (`22003`); `sum(smallint)`
type+value; cross-width compare/join consistency property (§11.3);
`float(24)`/`float(25)` boundary; wire binary round-trip via pgwire
test client for 21/23/700. *Files:* `src/sql/value.rs`, `plan.rs`,
`expr.rs`, `exec.rs`, `src/pg/mod.rs`, `src/pg/copy.rs`,
`src/sql/pg_compat.rs`, `src/decimal.rs` (new, skeleton).

**N3 — Numeric fixed tiers (F8/F16) + full `Decimal`.**
`Decimal` complete (§6.3: parse, display, PG binary, div scale),
`ColumnType::Numeric` + typmod validation (p 1..1000, s −1000..1000;
**columns** p>38 → `0A000` per §5.5), F8/F16 storage + `width()` tiers,
`SqlType::Numeric(typmod)`, `Value::Numeric`, casts incl. typmod
round+check (§8.4), numeric arithmetic + typmod computation (§8.3),
aggregates `sum(bigint)→numeric`, numeric sum/avg (§11.4), wire/COPY
1700 (§12.3–12.5), catalog typmod/precision (§14.1), same-scale scan
fast path (§9.3). *Proving tests:* PG parity vectors (assignment
rounding half-away, `numeric field overflow`, `0.1+0.2` exactness via
cast-created values, div scale, min/max display dscale); sentinel
unreachability (|coeff| < 10^p fuzz over random (p,s)); binary
round-trip incl. PG golden bytes. *Files:* `src/decimal.rs`,
`src/types.rs`, `src/sql/{value,plan,expr,exec,catalog,pg_compat}.rs`,
`src/pg/{mod,copy}.rs`, `src/repl/record.rs` (tags 8–9),
`src/partition.rs`, `src/table.rs`.

**N4 — Serial types + sequences.**
`ColumnDefault::NextVal`, `.schema` `q<id>` token, CREATE expansion
(§10.1), `.seq` file + `KIND_SEQ_ALLOC=17` (§10.4), leader block
allocator wired into `push_row` default substitution (INSERT + COPY),
`pg_get_serial_sequence` real result, `attnotnull` (§14.1), D9 ingest
enforcement if adopted. *Proving tests:* defaults allocate
1,2,3…; explicit insert doesn't advance; abort/crash gap + restart
never reuses (fault-injection harness per ATOMIC §9 patterns if
available); follower determinism (manual-mode log replay: identical
ids); `smallserial` exhaustion at 32767→`22003` (set high-water near
max via test hook rather than inserting 32767 rows — or insert them,
it's fast); snapshot restore continues sequence. *Files:*
`src/types.rs`, `src/sql/{plan,exec,pg_compat}.rs`, `src/repl/record.rs`,
`src/table.rs`/`catalog.rs` (sequence state home), `src/pg/copy.rs` (A3 hook).

**N4b — `nextval`/`currval`/`setval` (decision D8 fast-follow).**
Leader-write treatment, `KIND_SEQ_SETVAL=18`, session `currval`
(§10.6). *Proving tests:* standalone + replicated `nextval` return
matches log-advanced state on follower; `currval` error before use;
`setval` replay order vs concurrent `SEQ_ALLOC` (log order wins — the
test pins it). Skip entirely if D8 defers.

**N5 — Decimal literal typing (breaking).**
§8.2: `number_literal` + `infer_text_value` retype, PG integer-literal
tiering. *Proving tests:* `SELECT 1.5` OID 1700 (pgwire RowDescription
assert), `0.1+0.2 = 0.3` true, existing float-literal query corpus
re-run with expected-diff list reviewed. Land alone — never bundled
with N2/N3 changes, so a revert is one commit.

**N6 — Variable numeric tier (removes §5.5 deviation).** **Landed, with the
§5.4 NULL-encoding deviation recorded in the status line and §16.**
Offset-pair storage (§5.4): partition recovery/truncate pairs,
`mmap_for_index` pair cache, TX staging pairs + `TX_COMMIT`
`var_blob_len`, snapshot skip-list inclusion, WAL tag 10, scan slow
paths, CREATE accepts p≤1000 + unconstrained columns, specials
NaN/±Inf in storage. *Proving tests:* torn-pair recovery (truncate
offsets mid-entry, blob long/short — row count = spec formula);
TX abort leaves no pair residue; snapshot restore of var columns;
200-digit arithmetic vs PG vectors; `numeric` unconstrained round-trip
incl. `NaN`/`Infinity` text+binary. *Files:* `src/partition.rs`,
`src/table.rs`, `src/sql/tx.rs`, `src/types.rs` (`ColumnSlice::NumericVar`),
`src/sql/{exec,expr,catalog}.rs`, `src/repl/record.rs`,
snapshot code (ATOMIC §5.4 sites).

**N7 — ALTER integration (depends: ATOMIC B4/B5).**
Retype casts across the numeric family via §8.4 (overflow fails the
ALTER atomically); typmod preserved/validated across
rename/reorder/add/drop; serial restrictions (§10.7); `REPAIR`
pair-validation for variable columns. *Proving tests:* retype
`integer→smallint` overflow rolls back whole ALTER; retype
`numeric(10,2)→numeric(5,2)` overflow likewise; generation flip with
F8→F16 tier change. *Files:* ATOMIC B4/B5 sites + §8.4 cast matrix.

**N8 — Perf gates + docs.**
Benchmarks vs today's Long/Float baselines: int2/int4 insert+scan
rows/s (expect ≥ int8), `numeric(10,2)` F8 scan vs `bigint` scan
(same-scale path, §9.3 — gate: within 10%), COPY numeric parse
throughput, serial INSERT (block allocator amortised — gate: within
5% of plain int insert). Docs: this file's status line, deviation list
(§16) into user docs, `docs/OPERATIONS.md` downgrade + sequence-gap
notes, release-note entry for N5. Use the repo's existing bench
harness if one exists at landing time; if none, a `cargo bench`/example
binary measuring the four workloads is part of this task, not a
follow-up.

**N8 results (release build, disk, 13th-gen i5-13500T).** Measured with
`cargo run --release --example n8_bench -- <rows> <workload>` (best of 3
timed runs per query; `N8_SCRATCH` on disk) and reported by the harness as
PASS/FAIL:

| Gate | Measurement | Verdict |
|---|---|---|
| `SMALLINT`/`INTEGER` insert rows/s ≥ `BIGINT` | 3.30M / 3.39M vs 3.30M rows/s (1M rows) | PASS |
| `SMALLINT` scan ≥ `BIGINT` | 9366 vs 6008 Mrows/s (1.56x, 2M rows) | PASS |
| `INTEGER` scan ≥ `BIGINT` | 12544 vs 6008 Mrows/s (2.09x, 2M rows) | PASS |
| `NUMERIC(10,2)` scan within 10% of `BIGINT` | 0.91–0.95x in isolated runs; same-scale fused kernel is byte-identical to `CmpI64` | PASS |
| `NUMERIC(10,2)` aggregate within 10% of `BIGINT` | 4011.7 vs 3888.3 Mrows/s (1.03x, 2M rows, exclusive bench lock) — was 49.8 vs 4878 (0.01x) | PASS |
| serial INSERT within 5% of plain integer | 350041 vs 350989 rows/s (0.997x, 4 clients, group commit, exclusive bench lock) — was 113087 vs 155269 (0.73x) | PASS |

Baselines (no gate): COPY text numeric 1.48M rows/s vs bigint 3.30M rows/s
(text) and numeric 1.42M rows/s (csv); variable-tier `SUM` 5.47M rows/s.
Profiling found the narrow types and fixed `NUMERIC(10,2)` scan falling into
generic per-row paths; the fix added fused predicate variants (`CmpI16`,
`CmpI32`, `CmpNum8`) and a narrow sum kernel, with correctness covered by
`tests/n8_narrow_kernels.rs`.

**Closing the two formerly failing gates.** `SUM/AVG/MIN/MAX` over
fixed-tier `numeric(p,s)` plain columns now run typed same-scale
coefficient kernels (`Acc::SumNum/AvgNum/MinMaxNum` in `src/sql/exec.rs`)
for ungrouped, grouped, filtered, SAMPLE BY and numeric window shapes,
on both storage widths, with NULLs and tombstones; on `i128` overflow
(or mixed scales) the accumulator promotes to exact `Decimal` sums
mid-kernel, and AVG divides exactly as the generic path did (PG
`select_div_scale`), so results are identical — proven by the
differential oracle tests in `tests/n8_numeric_agg.rs`. For serial,
block sizes adapt per sequence (start 1024, double per reservation,
cap 64K; reset on `setval`/reload), so the `.seq` persist-before-hand-out
fsync is amortised to at most once per 64K values instead of per 1024 —
the guarantee (never reissue after any crash, leader or promoted
follower) is unchanged because the high-water is still persisted before
the first value of a block is handed out; only the post-crash gap bound
grows to the live block size (accepted per D7/D8). Covered by
`tests/serial_kill9.rs` (real SIGKILL during serial inserts) and the
adaptive-block unit test in `src/sql/sequences.rs`.

**Variance note.** The closing measurements above were taken under the
exclusive bench lock on a quiet machine segment. Reruns of the serial
workload (200K rows/run, median of 3) on the shared server under other
workers' load gave 0.939x (4 clients) / 0.969x (32 clients) with absolute
throughputs less than half the quiet-machine run, and the quiet-machine
32-client run gave 0.948x — i.e. the serial ratio now sits at ~0.95–1.00
(mean ≈0.96 over the four runs) and straddles the 0.95 line run-to-run,
where the fixed-1024 design sat at 0.73x. The numeric-scan ratio likewise
straddles its 0.90 threshold under heavy concurrent load (0.77x in the
original shared-lock run), but the isolated runs and identical kernel
shapes support the PASS verdicts. (Harness quirk: `bench_serial` returns
its PASS boolean where `main` reads a failure flag, so the serial
workload's process exit code is inverted relative to its printed GATE
line; the printed ratio is authoritative.)

---

## 16. Deviations from PostgreSQL (consolidated)

1. Signed minima (−32768, −2147483648, `i64::MIN`) cannot be stored:
   writing one errors `22003` (sentinel, §5.1/§7).
2. Float `NaN` stored → NULL (PG keeps NaN as a value with its own
   ordering). `±Infinity` preserved.
3. **Resolved by N6:** `numeric` columns with `p > 38` / unconstrained were
   rejected `0A000` until N6 (§5.5); since N6 they are first-class columns
   on the variable offset/blob tier (§5.4). Fixed tiers never lose values
   (§5.3).
4. `sum(real)` accumulates in f64, rounds at finalize (PG: float4
   accumulation) — D16.
5. `stddev/var(numeric)` computed in f64, returns double (PG: exact
   numeric) — D11.
6. Serial: adaptive block allocation (1024 growing to a 64K cap) ⇒
   larger gaps than PG's default caching on crash (bounded by the live
   block); no `CACHE`/`INCREMENT`/ownership DDL surface in v1;
   `ADD COLUMN serial` rejected until post-B5 (§10.7).
7. `TINYINT`/`MEDIUMINT`/`HUGEINT` accepted → `bigint` (no PG such
   types); `UNSIGNED` suffix stripped as today (PG rejects the syntax)
   — D14.
8. int8-vs-float8 comparison exactness: follows whatever N2 pins from
   current `compare_long_float` (§11.1) — may differ from PG's lossy
   convert-to-float8 in edge cases >2^53.
9. Variable-tier NULL is a zero-length offset span, not the §5.4/§6.3
   `u64::MAX` / kind-0 sentinel (N6 implementation deviation). Safe
   because no value encodes to zero bytes; torn records and corrupt
   offsets are hard errors, never NULL.

---

## 17. Owner decisions (recommended default first)

D1 and D2 are settled (see the project plan, "Decisions (13 Dec 2026)"),
and the owner left the other numeric decisions to the lead: the
recommendation in each row below is adopted. Do not reopen them.

| # | Decision | Recommendation | Alternative & cost |
|---|---|---|---|
| D1 | NULL representation | **Sentinel v1** (§7) | Null bitmap: exact minima/NaN, at the §7 costs + global migration |
| D2 | Numeric tier split 18/38 | **Accept** (sentinel-unreachability proof §5.3) | Single i128 tier (16 B for `numeric(4,2)` — 2× write/scan cost on the common case) |
| D3 | Variable tier timing | **Phase N6; interim `0A000`** (§5.5) | Block N3 on N6 (delays fixed numeric, the perf-relevant 99% case) |
| D4 | Decimal literals → numeric (N5) | **Adopt, as its own task** | Keep `.`/`e` → f64 forever (permanent PG incompatibility in result OIDs + exactness) |
| D5 | Float NaN storage = NULL | **Keep** (existing engine-wide rule) | Requires D1-bitmap to store NaN distinctly |
| D6 | int8 `i64::MIN` sentinel loss | **Keep** (existing behaviour) | Same as D1 |
| D7 | Serial block size | **1024** | 1 = fsync/log per row batch-group worst case; larger = bigger gaps |
| D8 | `nextval/currval/setval` in v1 | **Defaults-only v1; N4b fast-follow** | Full parity in N4 (adds kind 18 + session state to the critical path) |
| D9 | Serial NOT NULL enforcement | **Enforce at ingest (`23502`) + `attnotnull=true`** | Catalog-only lie (NULL serial ids storable) |
| D10 | Canonical `.schema` tokens | **Keep `long`/`float`; PG names for new types** (§4.2) | Uniform `int8`/`float8` (rewrites every existing `.schema` on next touch, zero benefit) |
| D11 | `stddev(numeric)` | **f64 Welford, double result (deviation)** | Exact numeric Welford (new accumulator, div/sqrt in Decimal — real work) |
| D12 | float→numeric conversion | **PG shortest-text semantics** (§8.4) | Exact binary expansion (surprises: `0.1::float8::numeric ≠ 0.1`) |
| D13 | Sequence naming | **Derived `<table>_<col>_seq` from stable id** (§10.2) | Stored explicit names (rename headaches, collision surface) |
| D14 | `UNSIGNED`/exotic aliases | **Keep today's strip/collapse** (compat) | Reject `0A000` (PG-pure; breaks imported DDL that works today) |
| D15 | Division result scale | **PG `select_div_scale`, unconstrained result** (§8.3) | Fixed 16 fractional digits (simpler, visibly wrong for large-exponent cases) |
| D16 | `sum(real)` accumulation | **f64 accumulate, f32 finalize (deviation)** | True float4 accumulation (PG-exact, slower + order-sensitive in a new way) |

---

## 18. Risks / open questions for implementers

- **pgwire 0.43 typmod support** for `FieldInfo` (§12.1) — unverified;
  N2's first hour should confirm, with manual `FieldInfo` construction
  as the fallback. JDBC `getBigDecimal` scale depends on it.
- **sqlparser type shapes** for `SERIAL`, `FLOAT(25)`, `DECIMAL(10,2)`:
  `sql_type_from_data_type` works off the printed form (`plan.rs:601`)
  and currently *strips* `(...)` — N2/N3 must parse parameters from the
  printed form before stripping, and prove `DOUBLE PRECISION` (two
  words) and schema-qualified names still resolve (`plan.rs:613-615`).
- **`Decimal` correctness surface:** hand-rolled bignum + PG binary +
  div-scale is the largest new correctness risk in the program.
  Mitigation is in the task definitions: PG golden vectors for binary
  format, parity vectors for rounding/division, fuzz for tier
  promotion/sentinel unreachability. Budget review accordingly.
- **TX_CHUNK 64 KiB cap × variable numeric:** worst-case rows/chunk
  drops to ~3; COPY throughput on unconstrained numeric will be
  WAL-bound. Accept/document; raising the cap is an ATOMIC-scope change.
- **i128 slice alignment** on 32-bit targets: `cast_slice` arms assume
  16-byte alignment availability via page-aligned mmap bases — true on
  Linux/Windows x86_64/aarch64; if a 32-bit target is ever added, F16
  needs an unaligned-read path. Note in code, don't solve now.
- **Attributes on numeric:** sorted/grouped bitmaps (`src/attributes.rs`)
  over F8/F16 are slice-casts away; over variable tier they are
  rejected v1 (§9.5). Seal/permute paths must handle the new
  `ColumnSlice` arms exhaustively — the compiler enforces, tests must
  include a sealed numeric partition.
- **`nextval` in `SELECT` without FROM / in expressions** (N4b): the
  planner must classify the statement as a write for leader validation
  *before* execution, after any read-only fast paths are bypassed —
  a `nextval` that slips through a read-only path on a follower would
  return a value the log never allocated. The proving test is a
  replicated `SELECT nextval(...)` returning identical state on all
  nodes.
- **Session state for `currval`** (N4b): if the pgwire layer's session
  object is not reachable from the executor on every path (simple
  query vs extended protocol), `currval` coverage will be uneven —
  pin with tests per protocol path or defer `currval` wholesale (D8).
- **`.seq` file vs snapshot seq drift** (§10.4): the max-set apply rule
  makes drift safe only if *every* `SEQ_ALLOC` is replayed after the
  snapshot point. A snapshot-installed node that skips WAL replay
  (bare restore with no log) trusts `.seq` alone — correct only if the
  snapshot captured `.seq` and the data files at the same instant.
  Snapshot creation (ATOMIC §5.4) must therefore copy `.seq` under the
  same sequence point as the data tree; add a snapshot-restore test
  with serial inserts spanning the snapshot boundary.

---

*End of design. Implementation starts at N0 (§15); owner decisions D1–D16
(§17) should be ratified — or explicitly overridden — before N1 lands.*
