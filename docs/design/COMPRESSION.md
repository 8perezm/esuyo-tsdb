# Column compression for closed partitions (KDB-PARITY item 9)

Status: **implemented (codecs, read path, publish, SQL, replication).**
`src/compress/` (codecs/block framing/`.cz`/manifest), manifest wiring into
`Partition`, the generation publish in `src/compression.rs`, the SQL
`COMPRESS TABLE` statement (which auto-closes older open partitions as part
of the statement — §6.1/§6.5/§8), kind-20 replication, and snapshot support
are all in tree and tested (`tests/compression_sql.rs`,
`scripts/check_compress_sql.py`). Still **not** implemented: the periodic
background sweep/policy config (§6.3/§15 task 7), the seal/vacuum piggyback
writer mode (§6.2), and the 1B-row performance gates (§15 task 10); this
document reports no compression numbers of its own except the small-scale
micro-benchmark described in Appendix C. All other performance figures
below are either existing measurements from `BENCHMARKS.md` (cited) or
**targets to validate** (labelled as such).

It builds on `docs/design/ATOMIC-COPY-AND-SCHEMA-CHANGES.md` (cited as
**ATOMIC**), `docs/design/DELETE.md` (cited as **DELETE**), and the landed
storage substrate they describe. `docs/KDB-PARITY.md` §3/§6 item 9 records
compression as *missing*; this design is what would close that gap.

**The one-sentence design:** only a **closed/sealed** partition may be
compressed; compression is a **new generation** whose column files are
self-describing block containers, written by the *same* background rewrite
machinery seal/vacuum already use, flipped with `CURRENT` under the existing
single-writer `.layout` rule, and declared as a **logged layout event** so
every node derives identical bytes and fences on descriptor mismatch; the open
day stays byte-for-byte raw, and a partition with no compression manifest
follows the exact existing mmap→`&[T]` path with no decode and no new I/O on
the query path.

**The load-bearing constraint (why this is not "just add a codec"):** the
read path is *borrowed*, not copied. `Partition::typed_slice`
(`src/partition.rs:4267`) returns `&[T]` pointing into a cached `Mmap`
(`mmap_for_index`, `:4158`), and `ColumnSlice` (`src/types.rs:1227`) is a
closed enum of borrowed typed slices that every typed kernel in
`src/sql/exec.rs` consumes. A decompressor produces *owned* bytes. Therefore
the only low-blast-radius integration is to cache decoded owned buffers inside
`Partition` and keep returning the same `&[T]` variants; a second hard
constraint is that a dozen sites derive row counts from `file_len / width`
(S§1.2) and would silently report zero rows for a compressed generation.
Both are addressed explicitly below; neither is hand-waved.

---

## 1. Grounding: what the code does today

Line numbers are anchors for implementers, not contracts; function names are
the contract.

### 1.1 Storage shape and the mmap read path

- `<root>/<YYYY.MM.DD>/<table>/` holds `.schema`, `.closed`, `CURRENT`,
  `.attrs`, `.deleted`, `.layout`, and generation subdirectories
  (`src/lib.rs:9-13`, `src/database.rs:10`). `resolve_storage_dir`
  (`src/partition.rs:45`) picks the generation `CURRENT` names, or the
  partition root for legacy generation 0.
- A column file is a flat little-endian fixed-width file with **no header**;
  row count = file length / width. Widths are Bool 1, Short 2, Int/Real/Symbol
  4, Long/Float/Timestamp 8, Numeric 8 or 16 (fixed tiers) or variable
  (`ColumnDef::fixed_width`, `src/types.rs:529-550`).
- Opening a partition mmaps nothing. `Partition` (`src/partition.rs:3522`)
  caches one `OnceLock<Option<Arc<Mmap>>>` per column (`:3536`), plus a
  `(offsets, blob)` pair for the variable numeric tier (`:3542`). First
  `float_column(name)` maps the file, validates length is a width multiple,
  and `cast_slice` reinterprets the bytes as `&[f64]` (`:4241`, `:4267`);
  `column(name)` (`:4498`) dispatches by schema type into `ColumnSlice`.
- Snapshot clones share the mmap `Arc`s but carry their own watermark and
  deleted-state (`snapshot_clone`, `:3684`); a seal flip cannot change what an
  in-flight query reads.
- Scan kernels consume plain slices and `CHUNK_ROWS = 262_144`
  (`src/sql/exec.rs:58`); narrow types already feed the same loop shapes and
  widen inside the kernel (NUMERIC-TYPES §9, `docs/design/NUMERIC-TYPES.md:706`).
  **Any decoder that keeps those loops intact preserves kernel speed; any
  design that replaces them with per-row decode does not.**

### 1.2 Row counts come from file lengths — the central hazard

Compression removes or replaces the flat column file, so every site that
divides a file length by a width is a place a compressed generation can be
misread as empty or corrupt. Verified sites include:

- `partition_dir_has_rows` (`src/partition.rs:69-77`) — used by partition
  listing/counting; a compressed generation with no raw `<col>` file would be
  reported as having **no rows**.
- `recover_partition_dir_inner` (`src/partition.rs:1023`, length checks at
  `:3257`, `:3300`) — truncates torn tails to min column length. It must not
  truncate a compressed container.
- `Partition::row_count` (`:3950`, length check `:3974`), `Table::row_count`
  (`src/table.rs:792`), and through it `physical_row_count_for_date`
  (`src/sql/catalog.rs:2322`) — the positional reservation/verification
  primitive for replication (`src/repl/apply.rs:990`, `src/sql/exec.rs:3789`).
- Seal's row count (`src/cluster.rs:596`), `current_layout_desc`
  (`src/partition.rs:1009`, `:1125`, `:1164`), `load_deleted_state`
  (`:1044`), offline conversion helpers (`:1330`, `:1811`, `:2851`),
  `schema_alter.rs:1526/:1546/:3251`, and `src/sql/tx.rs:1413/:1545`.

**Consequence (design rule R1):** introduce exactly one
`physical_rows(storage, schema)` helper that returns the manifest's declared
row count when `<storage>/.compression` exists and the old `len / width`
minimum otherwise, then migrate every site above to it. A compressed
generation's row count is a *declared, CRC-protected* value, never inferred
from a codec payload length.

### 1.3 Generations, layout descriptor, seal, vacuum, close

- `CURRENT` is flipped by `atomic_write_current` (`src/cluster.rs:487`:
  temp + fsync + rename + dir fsync); `generation_name(n)` =
  `gen-{n:06}` (`src/partition.rs:32`), `next_generation` counts from the
  local `CURRENT` (`:501`). Readers that opened the old generation keep it
  (`Partition::snapshot_clone`), so a flip is atomic to queries.
- `LayoutDesc` (`src/partition.rs:261-275`) = `{ epoch, body_rows,
  parted_crc, body_crc }`, persisted as a `v1` line in `.layout`
  (`:297-360`, file name `:248`). `body_crc` hashes the strings actually
  present in sealed slots plus run lengths (`:941`), not the whole dictionary.
- `seal_partition_dir` (`src/cluster.rs:573`) streams one column at a time
  through an mmap (`write_permuted_column`, `:437`, `map_column`, `:212`),
  permutes by `(sym_id, ts, old_pos)`, writes `.parted`, computes the new
  descriptor (`layout_desc_for_body`, `:526`), fsyncs, then flips `CURRENT`
  and writes `.layout`. Vacuum-on-seal filters tombstoned rows out of the
  permute input (`:602`, DELETE §9.1). Close- seal goes through the same path
  (`src/table.rs:1238-1245`, cited in DELETE §9.2); unclustered close only
  writes `.closed`.
- Generation contents are immutable once `CURRENT` names them; old generations
  are removed after the flip (Windows may defer while readers hold mmaps —
  ATOMIC §7/§8). **This immutability is what makes a compressed generation
  safe to mmap its manifest and share decoded buffers.**

### 1.4 DELETE tombstones and why compression must compose with them

- `.deleted` (pointer), `.del-<txid>.bm` (raw bit-packed bitmap), and `.layout`
  live in the *partition root*, not the generation directory; the pointer
  binds to a generation name plus a layout descriptor (DELETE §4.1/§4.2;
  `src/partition.rs:239-253`, `:545-700`).
- `DeletedState` is pinned per `Partition` handle (`:3561`) and shared by
  snapshot clones; kernels "decline-or-filter" over tombstones (DELETE §10.2).
- Seal/vacuum **filter** corpses and drop the pointer (DELETE §9.1/§9.5).
  ALTER **carries** the bitmap forward because it preserves positions
  (DELETE §22.2). Compression is position-preserving (§2.2 I3), so it belongs
  in the *carry-forward* family if a pointer is live at publish time.

### 1.5 Replication, snapshots, backup

- WAL kind numbers 1–19 are allocated (`src/repl/record.rs:16-70`): ALTER took
  14–16, the single-record `DeleteCommit` is 17 (`:50-58`), sequence records
  18–19. `TX_CHUNK_MAX_PAYLOAD` is 4 MiB (`:83`). The next free kind is **20**.
- Seals/vacuums are layout events under DELETE §8.4.3: leader-proposed,
  applied deterministically, `expected_desc` verified, mismatch ⇒ fence to
  snapshot. Compression must join that regime (§8).
- `create_snapshot`/`install_snapshot` (`src/repl/snapshot.rs:202`, `:726`)
  walk the tree and manifest every file with `(len, crc32c)`; `is_skipped_rel`
  (`:115`) excludes `wal`, repl state, `.tx`, `.seal-*`, `.alter-tmp*`, and
  unlisted TX staging. A compression generation manifest and block files are
  ordinary files and need no format change — only staging needs a skip rule.
- `backup_data_dir` (`src/ops.rs:1902`) copies the whole tree via `collect_tree`
  (`:1750`) with a CRC32C manifest and an offline data-directory lock. A
  restored tree opens through the ordinary recovery path.

### 1.6 Cost baseline (measured, for gates)

From `BENCHMARKS.md`: `sum(px)` full scan at 1B rows is **1.35 s warm / 5.28 s
cold** @4 threads (`:540-542`); 50M rows 422 ms / 0.95 GB/s (`:80`); an
attribute-assisted selective symbol query is **0.5 ms vs 2.8 ms** without
attributes (`:200`, `:235`); streaming seal reaches ~5.61M rows/s
(`:536`). These anchor §12: full-scan decode must stay near the warm scan,
but the 0.5 ms selective path is the one a naive whole-column decoder can
regress, so it gets its own gate and fallback policy.

### 1.7 What is absent today

- No codec code anywhere in `src/`; the only `attcompression` hits are
  catalog stubs (`docs/KDB-PARITY.md` verification note 3).
- No compression crate in `Cargo.toml`/`Cargo.lock` (no lz4/zstd/bitpacking)
  *before task 1 landed*. Task 1 adds `lz4_flex` (MIT, Apache-2.0 compatible,
  no C toolchain) for the byte-oriented block codec and pins it in
  `Cargo.lock` (§3.3, D2/D13); there is still no zstd dependency.
- `docs/design/DELETE.md` now opens as IMPLEMENTED (it used to say "DESIGN
  ONLY" although DELETE was already landed); treat the *code* as the
  substrate and the design doc as the specification of the invariants
  this design reuses.

---

## 2. Requirements, invariants, non-goals

### 2.1 Priority order (owner's stated priority: query speed)

1. **Uncompressed reads must not slow down at all.** No extra file open on
   the hot path, no decode, no changed bytes, no new lock.
2. **Compressed reads should be no slower than raw reads for full scans**, and
   must not regress the attribute-assisted selective path beyond the gate in
   §12.
3. Ingest (open day) must be byte-for-byte unchanged; no codec runs on the
   INSERT/COPY path.
4. Space savings and background CPU are secondary to 1–3; if a codec's decode
   cost fails a gate, leave that column raw (§3.4) rather than slow reads.

### 2.2 Normative invariants

- **I1 — Open day is raw.** The newest (open) partition is never compressed;
  no `.compression` manifest exists in its live generation.
- **I2 — Zero-cost raw path.** A generation without `.compression` follows
  the existing `mmap_for_index → cast_slice → &[T]` path exactly. The only
  new work is one `metadata`/open that returns `NotFound` at partition open
  (folded into the existing open pass), never per row or per query.
- **I3 — Compression is lossless and position-preserving.** Decoded values
  are bit-identical to the raw bytes, including NULL sentinels
  (`SHORT_NULL`/`INT_NULL`/`LONG_NULL`/`TIMESTAMP_NULL`/`SYMBOL_NULL`,
  `src/types.rs:33-43`) and float bit patterns (`FLOAT_NULL` is NaN;
  `REAL_NULL_BITS`, `:62`). No re-sort, no filtering, no re-interning.
  Consequently `.gidx`, `.parted`, `.attrs sorted`, and tombstone bitmaps keep
  exactly the same physical-position meaning.
- **I4 — Manifest travels with the generation.** `.compression` is inside the
  generation directory so a snapshot handle pinning that generation knows how
  to interpret its columns; `CURRENT` is the only pointer that changes at
  publish. No root-level mutable "is compressed" flag.
- **I5 — Every generation builder copies the manifest.** Seal, vacuum, ALTER,
  REPAIR, close-seal, and compression itself build generations; each must
  either write a correct new `.compression` or link/copy the source one
  atomically with its column files. Silently linking compressed columns into
  an unmarked generation is a correctness bug, not a cosmetic one (§7.3).
- **I6 — Compression is a replicated layout event.** Leader-only proposal,
  deterministic local recompute, logged record kind 20, descriptor+codec-CRC
  verification, fence on mismatch (§8).
- **I7 — A compressed generation is immutable.** No append, truncate, or
  in-place rewrite ever targets it; late rows follow §6.5.
- **I8 — Loud failure.** A missing, malformed, CRC-bad, or unknown-version
  manifest/payload is a hard open error (`Error::CorruptColumnFile` family),
  never a silent "treat as raw" fallback that could resurrect rows or report
  zero rows.

### 2.3 Non-goals (v1)

- Compressing the open partition or `:memory:` tables.
- Compressing the shared symbol dictionary file (`<root>/sym`); it stays
  append-only and untouched (DELETE §13.1).
- Column reordering, type change, or filtering as part of compression.
- Hot/online backup, encryption, zstd archival tier, per-column user hints
  (SQL surface), block-scoped range decode (§5.4), open-partition vacuum
  (DELETE §9.4), and any new SQL statement. Compression is policy-driven
  background work; an optional admin command is a follow-up (D9).

---

## 3. Codec evaluation per column type

### 3.1 What "decode cost" means here

The existing kernels read a `&[T]` straight from an mmap page: warm scans are
memory-bandwidth bound and the page cache supplies ~7 GB/s aggregate
(1.35 s for 8 GB at 1B rows, §1.6). A decoder adds a CPU pass before the
kernel sees the slice. Two shapes matter:

- **Full scan:** decoder cost is amortized over all rows; if decoding is
  close to memcpy speed and parallel across blocks, the combined pass stays
  near the raw scan. Target (§12): ≤1.25× raw warm for a full `sum(px)`-class
  scan on a compressed float column.
- **Selective/attribute query:** today it touches ~1000 rows of a partition
  and finishes in ~0.5 ms. A whole-column decode is the wrong shape here; it
  is the reason §5.4 exists and why a regression gate can disable compression
  for a table (D4).

Decode is parallelised with `rayon` across **blocks** (already a dependency,
`Cargo.toml:18`); a block is 65,536 rows (4 blocks per executor
`CHUNK_ROWS`, `src/schema_alter.rs:65`). Blocks are independent (§3.4), which
is what makes both parallelism and the deferred range-decode path possible.
All throughput figures in the table are **design targets to measure**, not
measurements.

### 3.2 Per-type evaluation

| Type (raw width) | Candidate codecs evaluated | Decode work per block | Decision |
|---|---|---|---|
| `Bool` (1 B) | bit-pack 1 bit/row; RLE | Bit extraction/byte expand (SWAR or 256-entry LUT); no branches per value | **BITPACK** (RLE for all-equal blocks). 8× space reduction, trivial decode. |
| `Short` (2 B) | FOR + bit-pack (width ≤16); raw LZ4 | Unpack + add bias; overwrite `SHORT_NULL` exceptions | **BITPACK_FOR** with exception list. |
| `Int` (4 B) | FOR + bit-pack (width ≤32); varint delta; LZ4 | Same as Short; `INT_NULL` exception | **BITPACK_FOR**. Varint is compact but branchy; fixed-width unpack keeps the loop autovectorizable. |
| `Long` (8 B) | FOR + bit-pack if observed range is small; delta bit-pack if monotone; LZ4 otherwise | Unpack/add or prefix-sum; `LONG_NULL` exception | **Hybrid, chosen by measured range/monotonicity at encode time; LZ4_BLOCK fallback; RAW if nothing pays.** |
| `Timestamp` (8 B ns) | (a) delta-of-delta + varint, (b) delta-of-delta + bit-pack, (c) LZ4 bits | (a) prefix-sum with a branch per varint; (b) prefix-sum with vectorizable unpack; (c) memcpy-like LZ4 | **(b) DELTA_BITPACK** per block, base value stored per block, `TIMESTAMP_NULL` exception; **(c) fallback for out-of-order/closed-but-unsealed tails**. Delta-of-delta is the kdb+-style choice; bit-packing the deltas is chosen over varint *for decode speed*, the owner's priority. |
| `Symbol` (4 B global id) | (a) dictionary of global ids + bit-packed indexes, (b) RLE runs (sealed body is clustered), (c) raw LZ4 | (a) small dictionary lookup + unpack; (b) run expansion; (c) LZ4 | **(a) DICT_BITPACK** (sorted distinct global ids in the block ⇒ deterministic), **(b) RLE** for constant runs; **never renumber the shared dictionary** — decode must yield the original `u32` ids so `.gidx`/`.parted`/`body_crc` stay valid. `SYMBOL_NULL` is an exception. |
| `Real`/`Float` (4/8 B) | Gorilla XOR; dictionary; bitwise LZ4/zstd | XOR bitstream has bit-level branches; dictionary lookup; LZ4 is memcpy-like | **LZ4_BLOCK on raw bytes** (bitwise, so NaN payloads and exact comparisons are preserved). Gorilla evaluated as a measured follow-up only. |
| `Numeric` fixed tiers (8/16 B coefficient) | FOR + bit-pack on the coefficient (two `u64` words for i128); LZ4 | Unpack/add; scale stays in `.schema` | **BITPACK_FOR / DELTA_BITPACK** on coefficients; `NUMERIC*_NULL` exceptions. |
| `Numeric` variable tier | delta+bit-pack offsets; LZ4 blob | Two decodes | Deferred: the tier itself is still landing (NUMERIC-TYPES task N6); design applies unchanged to its offsets/blob pair. |
| `Uuid` (16 B) | raw LZ4; CONST for all-equal | memcpy-like LZ4 | **LZ4_BLOCK**; the all-zero GUID is `UUID_NULL`. This type landed after the original table (see `src/types.rs`) — bitwise transport preserves all 16 bytes, so no exception list is needed. |

### 3.3 Codec suite and dependency choice

- Keep the **bit-pack/FOR/delta/dictionary codecs in-tree** in a new
  `src/compress/` module: they are small, fully testable, little-endian by
  construction, and have no dependency or toolchain risk. Fixed layouts and
  explicit exception lists make output deterministic across machines.
- For byte-oriented blocks use **`lz4_flex`** (pure Rust): fastest decode of
  the candidates, no C toolchain, no change to CI. `zstd` gives a better ratio
  but slower decode and a C build; it is the cold/archive tier candidate
  (D2), not v1.
- **Pin the suite.** A `codec_suite_version` (u32) is written in the manifest
  and in `EngineOptions`. A decoder refuses a version it does not know with a
  clear error; changing codec parameters or upgrading the compression crate
  means a new suite version. Codec choice for a column is a pure function of
  `(schema type, typmod, values, suite config)` — no clock, no hash iteration
  order, no CPU feature dependent output, no "first thread to finish" effects.

### 3.4 Block framing, exceptions, and raw fallback

- Every block is **self-contained**: it carries its own codec parameters
  (base, bit width, dictionary, exception list) and decodes without any
  state from the previous block. This is what permits parallel decode,
  range decode later, and block-local CRC validation.
- **Sentinels via exceptions.** A NULL sentinel (`i64::MIN`, `u32::MAX`, …)
  would wreck a FOR range or bit width. Encode it as a sorted
  `(position, raw_value)` exception list; the packed stream holds a
  placeholder of the chosen width and decode overwrites those positions.
  Bit-identical values are restored (I3), which is why kernels and tombstones
  see no change.
- **Per-column raw fallback.** Encode each column independently; if the best
  candidate's payload is ≥95% of the raw byte count, or the column is below
  `min_rows`/`min_bytes` (D10), write the raw `<col>` file and mark that column
  `RAW` in the manifest. A compressed generation may therefore contain a mix
  of raw and encoded columns; raw columns use the *existing mmap path
  unchanged*. This bounds worst-case decode and guarantees no space expansion.
- **Unknown/invalid codec id** in a manifest is a hard error (I8), never a
  skip.

---

## 4. On-disk format

### 4.1 Tree layout

```
<root>/<YYYY.MM.DD>/<table>/
  .schema  .attrs  .closed  CURRENT  .deleted  .layout   (existing, unchanged location)
  gen-000003/                          <- live generation (CURRENT)
    ts             raw fixed-width  OR absent (encoded)
    ts.cz          binary block container      (when ts is encoded)
    sym            raw / absent
    sym.cz
    px             raw / absent
    px.cz
    .compression   manifest (only when *any* column is encoded)
    .gidx          unchanged grouped index (copied verbatim)
    <cluster>.parted  unchanged parted index  (copied verbatim)
```

Rules:

- `.compression` exists **iff** the generation is compressed. Its presence is
  the only signal the read path checks; absence ⇒ raw path (I2).
- A column encoded as `RAW` keeps its `<col>` file and has **no** `<col>.cz`.
  An encoded column has `<col>.cz` and **no** `<col>` file (so no consumer can
  mistake it for raw bytes).
- Sidecars (`.gidx`, `.parted`) are copied byte-for-byte because compression
  preserves positions (I3). `.attrs`/`.closed`/`.deleted`/`.layout` stay in
  the partition root as today.
- Name files `.cmp-tmp-<epoch>-<col>` / `.compression.tmp` while building;
  these are always excluded from snapshots (§9) and GC'd by recovery (§11).

### 4.2 `.compression` manifest (normative text form)

Text, strict token counts, hex CRCs — deliberately the same style as
`.deleted`/`.layout`/backup manifests:

```
C1 <suite> <block_rows> <rows> <ncols> <header_crc32c_hex>
C <col_id> <codec_id> <flags> <decoded_len> <payload_len> <payload_crc32c_hex>
...  (one C line per schema column, in schema order)
```

- `C1`: version tag; unknown tag ⇒ hard error. `suite` = codec suite version
  (§3.3), `block_rows` = rows per block (power of two, default 65,536),
  `rows` = declared physical row count (R1), `ncols` = column count.
  **Correction:** `header_crc32c` = CRC-32C of the `C1` *fields* (`suite`,
  `block_rows`, `rows`, `ncols`) followed by all `C` lines, joined with `\n`.
  The original text covered only the `C` lines, which left the declared suite,
  block size, row count and column count unprotected inside the manifest — a
  single flipped digit could change the interpretation without any CRC
  detecting it (a violation of I8). The canonical text also fixes lowercase
  eight-digit hex and LF endings; parsers reject any non-canonical spelling.
- `C` line: stable column **id** from `.schema` v2 (or positional id for v1,
  ATOMIC §7), codec id (§4.4), flags (bit 0 = null-exceptions present,
  bit 1 = RLE all-equal, rest 0), `decoded_len = rows × width`,
  `payload_len` = `<col>.cz` byte length (`0` for `RAW`), `payload_crc32c` =
  CRC-32C over the whole container (`0` for `RAW`). The column name is
  validated against the schema by index, not stored, so a v2 rename that
  rebuilds the generation stays consistent.
- Written **before** `CURRENT` flips, by temp + fsync + rename + dir fsync
  (`atomic_write_current` discipline, `src/cluster.rs:487`).

### 4.3 `<col>.cz` binary container (normative)

All integers little-endian; the format is self-describing per block:

```
offset  size  field
0       8     magic "ESUYOCL1"
8       4     format_version = 1
12      4     codec_id (u32; same values as manifest)
16      8     row_count
24      4     block_rows
28      4     block_count = ceil(row_count / block_rows)
32      32    reserved (zero)
64     20*B   block directory: { offset u64, len u32, rows u32, crc32c u32 }
64+20*B ...   blocks, each 4-byte aligned; block bytes begin with a
              codec-specific self-describing header (base / bit width /
              dictionary length / exception count), then payload
```

- Block `i` covers rows `[i*block_rows, min((i+1)*block_rows, row_count))`.
  Its `crc32c` is validated before decode; a mismatch is a hard error (I8).
- The payload's own `payload_crc32c` in the manifest covers the entire file
  (magic through last block) and is what backup/snapshot manifests already
  verify with their own CRC layer — two independent checks, no shared state.
- Offsets are explicit so a range decoder can mmap once and seek; whole-column
  decode still walks blocks in order. **Correction:** alignment padding between
  blocks is zero and must be validated as zero, otherwise a flipped padding
  byte would leave a damaged container looking valid. Offsets are also checked
  to lie after the directory, on a 4-byte boundary, inside the file and not to
  overlap, and each block's declared row count is checked against
  `ceil(row_count / block_rows)` before any buffer is sized.

### 4.4 Codec ids

| id | Name | Applies to | Self-contained block header |
|---|---|---|---|
| 0 | `RAW` | any | none (no container; raw `<col>` file) |
| 1 | `CONST` | any, all values equal / all NULL | one raw value of the column width (1/2/4/8/16 bytes) + NULL flag — the original table wrongly limited it to 8/16 bytes |
| 2 | `BITPACK_FOR` | Bool, Short, Int, Long, Numeric tiers | bias (raw width) + bit width (u16) + exception count/list |
| 3 | `DELTA_BITPACK` | Timestamp, monotone Long/Numeric | base (raw width) + bit width + delta count + exception list |
| 4 | `DICT_BITPACK` | Symbol | sorted distinct global ids (u32 list) + bit width + exception list |
| 5 | `LZ4_BLOCK` | Real, Float, high-entropy Long/Numeric | uncompressed length (u32) + lz4 stream; bitwise transport |
| 6 | `ZSTD_BLOCK` | reserved (deferred, D2) | — |

### 4.5 Layout descriptor v2 (`codec_crc`)

Compression is position-preserving, so `body_rows`/`parted_crc`/`body_crc`
are unchanged by it — but the *representation* changes. To let replication
detect representation divergence (§8) and to make a snapshot certify the
exact compressed bytes, extend `LayoutDesc` with `codec_crc: u32` and accept
two line forms (`src/partition.rs:297-331`):

```
v1 <epoch> <body_rows> <parted_crc_hex> <body_crc_hex>
v2 <epoch> <body_rows> <parted_crc_hex> <body_crc_hex> <codec_crc_hex>
```

- `codec_crc = 0` for a raw generation (and for all existing v1 files), so
  **uncompressed partitions see no `.layout` change at all**.
- For a compressed generation, `codec_crc` = CRC-32C over the canonical
  manifest (`C1`+`C` lines) and every `<col>.cz` in schema order. It is a
  content fingerprint, not a security check.
- New code writes `v2` only when `codec_crc != 0`; `v1` remains the default,
  preserving byte compatibility with today's trees.
- An old binary rejects `v2` — consistent with the existing no-downgrade rule
  (§10).

---

## 5. Read path

### 5.1 Open and plan

`Partition::new` (`src/partition.rs:3565`) resolves `storage_dir` once and
adds one `metadata` check for `<storage_dir>/.compression`. If absent, the
`codec_plan` slot is `None` and **nothing else changes**. If present, parse
and validate the manifest (header CRC, per-column CRCs, row counts equal to
R1's physical rows, codec ids known, suite version known); failure is a hard
open error. Store `Arc<CompressionPlan>` on the `Partition` so snapshot clones
share it.

### 5.2 Decode and cache

Add a parallel cache beside `mmaps`:

```
decoded: Arc<Vec<OnceLock<Option<Arc<DecodedColumn>>>>>   // one cell per column
enum DecodedColumn { Bool(Vec<u8>), Short(Vec<i16>), Int(Vec<i32>),
                     Long(Vec<i64>), Real(Vec<f32>), Float(Vec<f64>),
                     Symbol(Vec<u32>), Numeric8(Vec<i64>), Numeric16(Vec<i128>),
                     NumericVar(Vec<u64>, Vec<u8>) }
```

- `typed_slice(idx)` (`:4267`) first checks `codec_plan[idx]`; `RAW`/absent ⇒
  the **existing** mmap path verbatim; encoded ⇒ take the decoded cell, and
  on first touch mmap `<col>.cz`, validate block CRCs, decode blocks in
  `rayon` parallel into a full-length `Vec<T>`, apply exceptions, and store
  the `Arc`. Return `&[T]` borrowed from that `Arc`, with the same lifetime
  discipline as today's mmap borrow (the `Arc` lives in `self`, only
  `close(&mut self)` can drop it).
- `column(name)` (`:4498`) is unchanged in shape; it just receives slices
  from decoded buffers for encoded columns. `ColumnSlice`, every kernel,
  `.gidx`/`.parted` gather, tombstone masking, and the streaming result path
  therefore need **zero changes**.
- Decoded buffers are pinned by `snapshot_clone` (share the `Arc`s) exactly
  like mmaps, so a decoder refresh or eviction cannot change an in-flight
  query's data.
- Determinism check for tests: a compressed fixture and its raw twin must
  produce byte-identical `ColumnSlice` values for every type, including all
  sentinels, across a raw↔compressed flip.

### 5.3 Memory budget

An owned decoded buffer is resident RAM, not page-cache-backed mmap: 274k rows
× 8 B ≈ 2.2 MB per column per partition. N partitions × M columns can exceed
budget. Add a process-wide LRU over `Arc<DecodedColumn>` with
`EngineOptions::decoded_cache_bytes` (D9), evicting only between statements;
pinned `Arc`s (snapshot clones, active queries) simply survive eviction.
Eviction never touches raw partitions and never changes correctness — the
next touch re-decodes from the immutable container.

### 5.4 Range decode (deferred, with fallback policy)

The right long-term shape for selective queries is to decode only the blocks
that cover a requested row range: add a `chunk_column(name, range)` API that
returns a chunk-owned typed buffer, and let `ChunkView` borrow it. That
requires a new `ColumnSlice::Encoded` variant or a per-chunk decoder and is a
large executor change; **v1 decodes the whole column once** (§5.2) and relies
on the cache amortising it across queries against the same partition template
(`BENCHMARKS.md:200` already documents that template reuse).

If the §12 selective gate fails, do **not** ship the executor change under
time pressure: instead constrain the compression policy by workload (D4) —
e.g. compress only columns that are always full-scanned, or only tables whose
selective queries are known to prune to whole partitions — and record range
decode as the named follow-up. This keeps the owner's priority intact.

### 5.5 Honesty checks (tests)

- A counter/hook asserts that a raw fixture calls `Mmap::map` and never enters
  `src/compress/`; a compressed fixture does the opposite for encoded columns.
- A compressed fixture with one `RAW` column asserts that column takes the
  mmap path (mixed-generation case, §3.4).

---

## 6. When and how a partition is compressed

### 6.1 Eligibility (all must hold)

1. Partition is **closed** (`.closed` marker) by the time it is encoded.
   As implemented, sealing alone is *not* sufficient: a sealed clustered
   partition can still accept late rows into an append tail, and a
   compressed generation cannot be appended to (I7). `check_compressible`
   therefore requires the `.closed` marker before encoding. The SQL
   `COMPRESS TABLE` statement supplies it itself for older-than-newest
   dates: the statement first closes such a partition (`Table::close_partition`
   locally; a logged `ClosePartition` record on a replicated leader — §8.2)
   and only then compresses it. A clustered close seals (vacuum-filtering
   any tombstones) before writing `.closed`; an unclustered close just
   flushes and marks. There is still no `CLOSE TABLE` SQL statement.
2. Not the newest **open** date-with-rows. The newest day may still receive
   rows, so SQL `COMPRESS TABLE` never auto-closes it: naming it explicitly
   while open (and not already compressed) is refused with a "newest"
   message, and the unqualified form skips it while compressing every
   older eligible day (reporting the newly-compressed count; 0 when there
   is nothing new). A newest day that is already closed stays eligible.
   The library/apply encoders additionally require `CURRENT` to name a
   generation whose descriptor is certified (§8.4).
3. No live tombstone pointer bound to the generation — **or** compression is
   piggybacking the seal/vacuum rewrite that already filtered corpses (§6.2).
4. Row/byte size above `min_rows`/`min_bytes` (D10).
5. Standalone, or replicated **leader** with compression enabled cluster-wide
   (§8).

A partition satisfying 1–5 is compressed **at most once per layout epoch**:
the new generation is marked compressed, so a later sweep sees nothing to do.

### 6.2 Piggyback on seal / close / vacuum (preferred path)

`seal_partition_dir` (`src/cluster.rs:573`) and vacuum's survivor copy already
build a complete new generation off-lock, stream one column at a time, and
flip `CURRENT`. Compression becomes a **writer mode** for that build:

- After the permutation/filter is decided, each output column is offered to
  the encoder; if it pays, write `<col>.cz`, else write raw `<col>`.
- Write `.compression`, copy `.gidx`/`.parted` verbatim, compute
  `codec_crc`, bump `.layout` epoch to `v2`, fsync everything, flip `CURRENT`
  (existing `atomic_write_current`), then drop the old generation.
- Tombstones: seal/vacuum already filtered them and the pointer is inert;
  no carry-forward needed (DELETE §9.1/§9.5).
- This is where most historical data gets compressed: CLUSTER BY tables are
  routinely sealed, and the rewrite is already paid for.

### 6.3 Background compress sweep (for already-sealed/closed raw generations)

A periodic sweep (same driver slot as DELETE's auto-vacuum, task 9 there)
selects eligible partitions, ordered oldest-first, one at a time:

1. Resolve storage via R1; read `.compression` (absent ⇒ candidate).
2. Build `<gen-(n+1)>` off-lock: decode source columns through the §5.2
   reader abstraction (works for raw and already-compressed sources), encode
   to the target plan, copy sidecars, write manifest, fsync.
3. Under `commit_guard`: re-validate (no `.closed` change, no schema-version
   change, no live tombstone appeared, `CURRENT`/`LayoutDesc` unchanged),
   bump epoch + `codec_crc`, flip `CURRENT`, invalidate cached partition
   templates (`invalidate_date` path used by seal), drop old generation.
4. Replicas: propose `CompressPartition` (§8) rather than flipping locally.

Precondition 3 of §6.1 means a DELETE landing during the build forces a
**discard** (like DELETE §9.5's vacuum race), not a carry-forward: the sweep
retries later, possibly after vacuum filtered the corpses. This is the
simplest correct composition and avoids a second two-file atomic flip.

### 6.4 Crash discipline

Build off-lock, then one flip is the commit point; mirroring seal (§1.3) and
DELETE §18:

| Crash point | On-disk state | Recovery |
|---|---|---|
| During build | partial `gen-(n+1)` + `.cmp-tmp-*` | Old generation still `CURRENT`; orphan GC (§11). |
| Manifest written, before flip | complete new gen, old `CURRENT` | Orphan GC; optional adoption if validated (v1: GC + retry). |
| After rename of `CURRENT`, before `.layout`/dir fsync | new gen live, stale descriptor | `sync_dir` ordering makes this rare; recovery heals a missing/v1 descriptor deterministically from the manifest (`epoch+1`, computed `codec_crc`) — the manifest is authoritative and the descriptor is derived state. An existing v2 `codec_crc` that disagrees with the live payload ⇒ hard error, not a guess. |
| After flip, before old-gen cleanup | both generations present | Old gen GC'd at next open (Windows: deferred while mmaps live). |
| Torn/flipped payload in a **live** generation | manifest/CRC/rows mismatch | Hard open error (I8); restore from replica/snapshot. |

### 6.5 Late rows

- **Late row for an open date:** ordinary append; that partition is raw (I1).
  In particular the newest open day keeps accepting INSERTs while older
  days are being closed/compressed by `COMPRESS TABLE` (standalone
  encoding is lock-free; only close/publish take the commit lock briefly.
  In replicated modes the statement runs under the pipeline barrier/gate
  like `SEAL`, so pipelined INSERTs queue behind it for its duration).
- **Late row for a closed/compressed date:** **refused** with
  `Error::PartitionClosed` (SQLSTATE `55000`): "partition … is closed:
  late rows for a closed/compressed date are refused (a closed partition
  is immutable and there is no reopen; …)". There is no append into a
  compressed generation (I7) and **no reopen**. If late rows for such a
  day are needed afterwards, either (a) send them to a newer (open) date
  or a separate table, or (b) restore a backup taken *before* the
  partition was closed, re-apply the late rows there, then re-close and
  re-compress. Never hand-delete the `.closed` marker: on a replicated
  cluster that would diverge nodes, and the generation may already be
  encoded.
- **Replication replay:** an `Append`/`TX_CHUNK` arriving for a partition
  whose live generation is compressed is a **layout divergence** (a record
  from before the compression should have been applied before it in seq
  order). The applier must **fence** (§8.3), never try to append into encoded
  bytes or "decompress in place".
- **Future reopen (explicitly deferred):** a `REOPEN`-style operation would
  build a fresh **raw** generation containing decoded prior rows plus the
  late tail, remove `.closed`, and let compression re-run after re-close.
  That is a rewrite, not an in-place append, and needs its own design.

---

## 7. Interaction with DELETE, vacuum, ALTER, seal, close

### 7.1 DELETE (tombstones over compressed columns)

- Tombstones are bitmaps over **physical positions**; compression preserves
  positions (I3). Decode then mask — the DELETE reader discipline
  (DELETE §10.2) is applied to decoded `&[T]` slices with no change.
- Precondition §6.1.3 keeps the background sweep away from live tombstones;
  piggyback paths filter corpses as they already do. A DELETE publishing
  during a compression build invalidates the build at the recheck (§6.3).
- A DELETE publishing **after** compression is fine: its bitmap binds to the
  compressed generation's descriptor; decoded slices have the same positions
  and the same sentinel values, so `deleted_count`, `any_deleted_in(range)`,
  and vacuum thresholds mean exactly what they meant before.

### 7.2 Seal, close, vacuum

See §6.2. Ordering in replicated mode is seq-defined: `Seal`/`Close`/
`Vacuum`/`CompressPartition` are all logged layout events (DELETE §8.4.3), so
"seal then compress" or "vacuum-filter then compress" is the same sequence on
every node. A seal record logged between `CompressPartition` begin and publish
fences the compressor, never produces a half-representation.

### 7.3 ALTER (the sharp edge)

- ALTER builds a new generation per partition (`src/schema_alter.rs`). Its
  build reads source columns through the abstract reader (§5.2): an encoded
  source must be decoded into the new generation. The new generation is
  **raw** by default (policy may re-compress it in a later sweep).
- **I5 audit is mandatory:** DROP/RENAME/REORDER/COPY COLUMN may currently
  hardlink column files into a new generation (ATOMIC §8). Hardlinking a
  `<col>.cz` without also linking/writing the matching `.compression` would
  yield a generation the reader interprets as raw with missing columns.
  Every generation builder must be audited in one task (§15, task 5).
- Ordering: a schema-version change during a compression build discards it;
  a compression flip during an ALTER build changes the descriptor and the
  ALTER publish recheck discards/retries. POST-ALTER compression re-runs from
  the new raw generation. ALTER's carry-forward of tombstones (DELETE §22.2)
  is unaffected because compression's precondition excludes live pointers.

### 7.4 Summary matrix

| Pair | Rule |
|---|---|
| Compress ↔ INSERT/COPY on same date | SQL `COMPRESS TABLE` auto-closes older-than-newest open dates first (logged `ClosePartition` when replicated), then compresses; the newest open day is refused/skipped. Once closed, INSERT/COPY for that date get `PartitionClosed` (55000) — see §6.5 for the late-row options. |
| Compress ↔ DELETE | Background build discarded if a DELETE publishes before the recheck; after publish, bitmap applies to decoded slices normally. |
| Compress ↔ SEAL/CLOSE/VACUUM | Piggyback on the same rewrite, or fence/discard if a layout event interleaves. |
| Compress ↔ ALTER | Schema-version and descriptor recheck; discard and retry; hardlink audit (I5). |
| Compress ↔ SELECT | Snapshot clones pin generation + decoded buffers; no reader waits for the build. |
| Compress ↔ snapshot/backup | Staging excluded (§9); committed manifest is ordinary data. |

---

## 8. Replication determinism

### 8.1 New WAL record kind

`KIND_COMPRESS_PARTITION = 20` (next free after `KIND_SEQ_SETVAL = 19`,
`src/repl/record.rs:70`; D11). Payload follows the existing hand-rolled
little-endian convention (`:1-7`):

```
CompressPartition {
  table: String,
  date: Date,
  source_desc: LayoutDesc,      // descriptor at proposal
  expected_desc: LayoutDesc,    // post-compression, includes codec_crc
  suite: u32,
  plan_id: u32,                 // frozen codec config from EngineOptions
}
```

No compressed bytes travel through the WAL. Each node compresses its own
identical logical columns (seal does the same today for sorts) — background
CPU ×N, but nobody is waiting on it, and WAL volume is O(1) per partition
instead of O(compressed bytes). If WAL volume ever matters more than CPU,
shipping bytes is a measured follow-up, not v1.

### 8.2 Leader and follower apply

- **Leader sweep** proposes the record under the same gate used by
  `repl_seal` (`src/sql/exec.rs:606-641`), then applies locally through the
  *same* apply path as followers (no leader-only branch).
- **SQL `COMPRESS TABLE` (close-before-compress).** Under the pipeline
  barrier + write gate/lock the leader first runs the §6.1 preflight
  (partition exists, seal column valid, no unvacuumable live tombstone,
  no open COPY transaction touching a candidate — all validated *before*
  anything is logged), then logs one `ClosePartition` per still-open
  candidate date and waits for it to be applied/acked and for `.closed`
  to have actually landed, and only then records each
  `CompressPartition` with the post-close source descriptor. Followers
  therefore apply seal+close then compress deterministically at the same
  log positions; no new WAL kind was needed. A crash between the two
  phases is retryable: the retry finds the day closed and goes straight
  to the compress phase. `rows_affected` is the number of partitions the
  statement newly compressed.
- **Apply** (`src/repl/apply.rs`, `apply_kind_locked`):
  1. Compare `source_desc` to the local `.layout` cache. Mismatch ⇒ **fence**
     (DELETE §8.4.5): apply nothing, halt `applied_seq`, poison with a
     `LayoutMismatch` reason, snapshot resync is the only exit.
  2. Run the deterministic compression build (§6.3) locally.
  3. Compare the computed post descriptor (including `codec_crc`) to
     `expected_desc`. Mismatch ⇒ fence (never skip-and-continue). This
     catches codec/crate-version divergence, dictionary divergence feeding
     symbol compression, and tampered trees.
  4. Match ⇒ flip `CURRENT`, write `.layout` v2, publish/invalidate templates,
     record `TxOutcome::Committed`, advance the seq. Replay of an already
     applied record re-validates and no-ops (idempotence).
- Missing table at apply ⇒ poison-skip (the TX substrate rule, DELETE §8.3);
  a present table with a wrong descriptor is never skipped.

### 8.3 What determinism requires (and how it is proved)

- Codec output is a pure function of input values and a frozen `plan_id`
  (§3.3): sorted dictionaries, fixed block boundaries, fixed exception
  ordering, no uninitialised padding (zero it explicitly before CRC), no
  platform-specific SIMD output, pinned crate version recorded in `suite`.
- Test: compress the same fixture on two nodes, byte-compare every
  `.compression` and `<col>.cz`, and assert equal `codec_crc`.
- Test: tamper one node's `.compression` (`codec_crc` mismatch) ⇒ next
  `CompressPartition` or DELETE fences that node, zero wrong bytes applied;
  snapshot resync converges with byte-identical containers.
- Raft uses the identical apply path through the pipeline
  (`src/repl/raft.rs`, DELETE §8.5); no transport-specific codec logic.

### 8.4 Upgrade/bootstrap gate

Like DELETE's `layout_base` (DELETE §8.4.7), compression records are gated:
a cluster accepts kind 20 only after all voters run the new binary and the
layout base is established. Pre-upgrade trees have no `.compression` and are
raw; they become candidates only through a normal post-seal/sweep cycle.
Mixed-version clusters must not receive compression records (old binaries
fail kind-20 decode) — identical rule to all post-19 kinds.

---

## 9. Snapshots, backup, followers, read-only opens

- **Snapshots:** `create_snapshot` (`src/repl/snapshot.rs:202`) copies the tree
  under the repl lock; committed `.compression` and `<col>.cz` are ordinary
  files and are included with `(len, crc32c)` in the manifest, so a snapshot
  taken after a compression commit is self-describing and `verify_dir_
  against_manifest` (`:671`) already checks it. Extend `is_skipped_rel` (`:115`)
  with a dedicated rule: skip `.compression.tmp` and `.cmp-tmp-*` always, and
  skip any `.cz` whose manifest line is not in the same tree walk (interim
  rule mirroring DELETE §14.2; with A4's `open_tx` list, staging of a listed
  tx may be included and replay will redo it). A compression build is a layout
  event, so a snapshot taken mid-build simply replays the kind-20 record after
  install — no special manifest section is needed.
- **Install:** `install_snapshot` (`:726`) verifies by manifest, restores the
  tree, clears layout fences at the snapshot seq, and replays later records;
  the restored `.compression` is validated by §5.1 at open.
- **Backup:** `backup_data_dir`/`collect_tree` (`src/ops.rs:1902`, `:1750`)
  copy everything except lock state; compressed generations are simply
  smaller. Staging orphans in a backup source (interrupted build) are
  harmless: recovery GCs them. Restore requires the new binary (§10).
- **Read-only second processes:** resolve `CURRENT` on open/refresh as today;
  a flip to a compressed generation is picked up by the same refresh path
  that already re-reads `visible`/`.deleted` (DELETE §13/§4.3). Compressed
  generations are immutable, so no new freshness mechanism is introduced.
- **Metrics/ops:** expose compressed bytes, raw bytes, per-column codec id,
  and decode-cache hit/miss through the existing `/metrics` registry
  (`src/ops.rs`, docs/OPERATIONS.md update in task 9).

---

## 10. Upgrade compatibility

- **New code reading old trees:** no `.compression` ⇒ raw path; no schema
  migration, no bulk rewrite, no `.layout` change. Upgrade is a no-op until
  policy compresses a closed partition (D1).
- **Old code reading new trees:** no codec awareness, no `<col>` file for
  encoded columns ⇒ loud `CorruptColumnFile` or empty-partition misread.
  **Downgrade/rolling upgrade is unsupported**, consistent with ATOMIC §7:
  stop all → upgrade all → start; backups from new code restore only into new
  code. Document in `docs/OPERATIONS.md`.
- **WAL:** kinds 1–19 replay unchanged; kind 20 recorded in `layout_base`
  gating (§8.4). Snapshot manifests stay path lists; `.compression` is just
  another listed file.
- **Codec suite evolution:** `suite` in the manifest and `plan_id` in the
  record make parameter changes explicit; decoders refuse unknown suites.
  Changing the lz4/bitpack implementation requires a new suite version, never
  an in-place reinterpretation of existing containers.
- **Upgrade runbook:** upgrade binaries → establish `layout_base` → enable
  compression policy → sweep oldest closed partitions first. Keep the
  pre-compression generation until the flip and fsync are durable; a restored
  backup made before the upgrade stays readable by the new binary.

---

## 11. Recovery (normative order) and crash matrix

Recovery extends `Database::recover_all` (`src/database.rs:655`), slotted
after COPY/DELETE journal roll-forward (ATOMIC §2.4, DELETE §18) because row
counts must be trusted before manifest validation:

1. Resolve `CURRENT` and read `<storage>/.compression` if present (I8 on
   parse failure).
2. For a compressed generation: **skip length-based truncation**; instead
   verify manifest header CRC, `rows` agreement via R1, per-column
   `payload_crc32c`, block CRCs for blocks actually read, and `codec_crc` in
   `.layout` v2. A missing/v1 `.layout` (crash between the `CURRENT` flip
   and the descriptor write) is healed forward deterministically from the
   manifest; an existing v2 `codec_crc` mismatch — like any other live
   payload mismatch — is a hard open error.
3. For raw generations: existing truncation/validation unchanged.
4. Validate `.deleted` pointers against the (now correctly derived) row count
   and descriptor (DELETE §18 step 4). A pointer bound to a generation that a
   compression flip superseded is inert only if it was explicitly carried
   forward or filtered (§7.1); v1's precondition avoids the ambiguous case.
5. Orphan GC (under the open-time writer lock, like `cleanup_tx_staging`):
   remove unreferenced `gen-*` dirs, `.cmp-tmp-*`, `.compression.tmp`, and
   unreferenced `.cz` files. Never delete a file the live manifest names.
6. Replicated roll-forward: replay kind-20 records at/below the snapshot seq
   as validated no-ops; apply records above it with descriptor check (§8.2).

The crash matrix is in §6.4. The invariant it proves: **the `CURRENT` flip and
its manifest/`.layout` are one atomic publish point**; before it the old
generation is authoritative and complete, after it the new one is complete,
and no reader can observe a column whose codec identity is unknown.

---

## 12. Performance budgets and acceptance gates

Targets (validate in task 10; each is a pass/fail gate, not a promise):

| Gate | Target | Why |
|---|---|---|
| Raw read path | **0** new bytes decoded, **0** new allocations, mmap-counter unchanged on raw fixtures | Owner's first priority (I2). |
| Full-scan compressed `px` (float) | ≤1.25× the 1.35 s @1B warm raw scan (≤~1.7 s) using LZ4, parallel across 65,536-row blocks | Decode must not dominate. |
| First touch of one 274k-row compressed column | ≤100 ms @4 threads, then cached | Amortised across queries on the same template. |
| Selective query with attributes on | ≤2× the measured 0.5 ms baseline (≤1 ms) **or** policy disabled for that table (D4) | The shape a whole-column decoder hurts. |
| Symbol decode (4 B/row, dictionary) | decoded slices byte-identical; decode ≤0.5 s @1B parallel | `.gidx`/`.parted` correctness + speed. |
| Insert/open partition | p99 unchanged from no-compression baseline | I1: codec never on the ingest path. |
| Insert while compressing | INSERT p99 ≤1.1× baseline while the background job runs (low-priority threads) | Background CPU work must not hold up inserts. |
| Space | ≥2× reduction on at least 3 of 5 representative columns; **zero** expansion (RAW fallback) | Value parity with kdb+ block compression. |
| Replication | WAL bytes per compression = O(1) per partition; converged nodes byte-identical | §8.1/§8.3. |
| Memory | decoded cache ≤ `decoded_cache_bytes`; no unbounded growth over many partitions | §5.3. |

Numbers get published into `BENCHMARKS.md` with the existing 1B-row harness
(`examples/bench.rs`, `tests/perf_reads_differential.rs`); a failing full-scan
or selective gate blocks enabling compression by default (D1).

---

## 13. Owner decisions (recommended default for each)

| # | Decision | Recommendation |
|---|---|---|
| D1 | Default policy | **Opt-in only** (per table, or for partitions older than a chosen age), as in kdb+. Never on by default: query speed comes first. |
| D2 | Byte codec | **`lz4_flex`** for v1; zstd reserved (id 6) as a measured cold-tier follow-up. |
| D3 | Block rows | **65,536** (4 per executor chunk; matches `src/schema_alter.rs:65`). |
| D4 | Selective-query regression | Whole-column decode in v1; if the ≤2× gate fails, **restrict policy** and defer §5.4's range decoder rather than slow reads. |
| D5 | WAL content | Local deterministic recompute + descriptor/codec-CRC fence; no compressed bytes in the log. |
| D6 | Triggers | Piggyback seal/close/vacuum + background sweep of old raw generations; no ad-hoc compression of open dates. |
| D7 | Late rows | Keep `PartitionClosed`; no append into compressed generations; reopen is a future rewrite. |
| D8 | DELETE composition | Sweep requires **no live tombstone**; piggyback path filters corpses; otherwise discard+retry. |
| D9 | Ops surface | Implemented as the `COMPRESS TABLE [t] [FOR DATE '…']` SQL statement plus `/metrics`. Encoding requires a `.closed` partition; SQL `COMPRESS TABLE` closes older-than-newest `open` partitions itself as part of the statement (logged `ClosePartition` when replicated — §8.2) and refuses/skips the newest open day, so SQL-only clients can compress. There is still no standalone `CLOSE TABLE` statement. |
| D10 | Minimum size | Skip columns <1,048,576 raw bytes (tunable); RAW if best payload ≥95% of raw. |
| D11 | Kind number / format | Kind **20**; `.layout` v2 adds `codec_crc`; v1 lines unchanged for raw generations. |
| D12 | Decoded cache | `decoded_cache_bytes` default 512 MB, LRU between statements (tune with data). |
| D13 | Suite version | Pin crate versions in `Cargo.lock`; unknown suite ⇒ hard error; no rolling upgrades. |

---

## 14. Alternatives considered and rejected

- **Compress the open partition / hot columns.** Rejected: decode on the hot
  read path and a rewrite race with every INSERT. Violates I1/I2.
- **Compress in place (rewrite `<col>` in the live generation).** Rejected:
  readers pin mmaps, `CURRENT` would not protect them, recovery's
  `len / width` invariant breaks, and there is no atomic generation boundary
  for snapshots. New generation only.
- **A root-level "compressed" flag.** Rejected: a snapshot pinning a
  generation could read it under the wrong interpretation (torn flag vs
  `CURRENT`). Manifest inside the generation (I4).
- **Ship compressed bytes in WAL.** Rejected for v1: O(bytes) log traffic on a
  background operation, plus a new interpretation dependency at apply.
  Local recompute is deterministic and cheap relative to no user wait.
- **Predicate/content re-evaluation per node.** Rejected (DELETE §8.4.1 O5):
  non-deterministic predicates, N× full scans, silent logical divergence.
- **Varint delta-of-delta for timestamps.** Rejected in favour of bit-packed
  deltas: branchy per-value decode is slower than fixed-width unpack on the
  vectorising kernels, with little extra ratio at day-shaped delta ranges.
- **Gorilla XOR / zstd in v1.** Deferred: XOR has bit-level decode branches;
  zstd trades decode speed for ratio, contrary to the owner's priority.
- **Replace typed kernels with per-row decode.** Rejected outright: it would
  throw away every measured scan/join/aggregate fast path in `exec.rs`.

---

## 15. Implementation tasks (ordered; each leaves the tree green)

Existing suites stay green; every task adds happy-path **and** failure/edge
tests. No task exposes a half-correct compressed generation to users — tasks
1–4 are pure plumbing and fixtures, task 5 wires recovery, task 6 wires the
rewrite, task 9 turns on policy last.

**Task 1 — `src/compress/` primitives (no integration).**
Scope: new `src/compress/{mod.rs,bits.rs,bitpack.rs,delta.rs,dict.rs,lz4.rs,container.rs,manifest.rs,tests.rs}`,
`Cargo.toml` (+`lz4_flex`), export from `src/lib.rs`. Pure encode/decode
functions, 65,536-row blocks, explicit exception lists, zeroed padding.
Tests: round-trip for every type incl. all sentinels and NaN bit patterns;
sizes 0, 1, 7, 8, 262,145; bit-width overflow; corrupt block CRC; manifest
CRC mismatch; unknown codec/suite; deterministic re-encode byte equality.

**Task 2 — Manifest + container I/O and `LayoutDesc` v2.**
Scope: `src/partition.rs` — `CompressionManifest` parse/write/validate,
`.cz` container read/validate, `codec_crc`, `LayoutDesc::{parse_line,
to_line, read_from, write_atomic}` accept/produce v2, `physical_rows`
helper (R1) added but not yet migrated. Tests: v1/v2 round trip; v1 still
byte-identical for raw partitions; strict token/hex parsing rejects trailing
fields and bad versions; R1 returns manifest rows.

**Task 3 — Read path.**
Scope: `src/partition.rs` — `codec_plan`/`decoded` cells on `Partition`,
`typed_slice`/`column` routing (raw path byte-identical), `snapshot_clone`
sharing, decode cache LRU hook (`EngineOptions` field added with default),
metric counter. Tests: raw fixture takes mmap path; compressed fixture
byte-identical `ColumnSlice` to its raw twin; mixed raw/encoded generation;
corrupt live payload is a hard error; snapshot clone pins decoded buffers
across a simulated re-decode; cache eviction re-decodes correctly.

**Task 4 — Migrate row-count sites (R1).**
Scope: `src/partition.rs:69-77, :1023/:3257/:3300, :3950/:3974, :1009,
:1044, :1125, :1164, :1330, :1811, :2851`, `src/table.rs:792`,
`src/sql/catalog.rs:2322`, `src/cluster.rs:596`, `src/schema_alter.rs:1526/
:1546/:3251`, `src/sql/tx.rs:1413/:1545`, plus any site found by the audit.
Tests: compressed partition listed with correct row count; positional apply
reserves against manifest rows; recovery does not truncate a `.cz`; a
compressed partition with manifest rows ≠ sidecar length is a hard error.

**Task 5 — Generation builders + manifest audit (I5).**
Scope: make seal/vacuum/close-seal/ALTER/REPAIR builders carry or write
`.compression` correctly; add the "generation builder checklist" test helper
that opens every built generation through §5.1 and validates its manifest.
Tests: hardlink-based ALTER on a compressed source keeps a valid manifest;
DROP/RENAME/REORDER preserve decodability; a builder that omits the manifest
is caught by the helper (negative test).

**Task 6 — Compression build + publish (standalone).**
Scope: new `src/compression.rs` (build/sweep), `src/cluster.rs` seal/vacuum
writer mode (§6.2), `src/sql/catalog.rs` flip/publish + `invalidate_date`,
fault hooks mirroring `set_seal_fault` points 1–5. Tests: seal-on-compressed
policy → compressed gen, tombstones filtered, `.parted`/`.gidx` preserved,
epoch/codec_crc bumped; DELETE between build and recheck discards; late append
to closed compressed date still `PartitionClosed`; every §6.4 crash row as a
fault-injection case; orphan GC.

**Task 7 — Background sweep + config.**
Scope: `src/sql/mod.rs` (`EngineOptions` policy: enabled tables, suite,
plan_id, block rows, min bytes, cache bytes, sweep interval), sweep driver,
`src/ops.rs` metrics. Tests: eligible/ineligible boundaries (open date, tiny
partition, live tombstone, already compressed = no-op); one-partition-at-a-
time; concurrent DELETE discard; sweep no-op when policy off; metrics reflect
raw vs compressed bytes.

**Task 8 — Replication.**
Scope: `src/repl/record.rs` kind 20 + payload, `src/repl/apply.rs` apply arms
and fence, leader proposal in the sweep, Raft branch unchanged through shared
apply. Tests: two-node and 3-node converge with byte-identical containers;
determinism byte-compare; tampered descriptor ⇒ fence + zero bytes applied;
snapshot resync converges; replay idempotence; kind-20 gated before
`layout_base`.

**Task 9 — Snapshots/backup/docs.**
Scope: `src/repl/snapshot.rs` skip rule; `src/ops.rs` backup round-trip test;
`docs/OPERATIONS.md` (upgrade runbook §10, no-downgrade, space numbers),
`docs/REPLICATION.md` (kind 20, layout regime), `docs/KDB-PARITY.md` item 9
status, `README.md` on-disk layout section. Tests: snapshot mid-build excludes
staging and replays kind 20; snapshot post-commit opens with manifest valid;
backup → restore → open → identical query results.

**Task 10 — Performance gates.**
Scope: extend `examples/bench.rs`/`tests/perf_reads_differential.rs` with
compressed fixtures; publish §12 numbers into `BENCHMARKS.md`; tune D1/D3/D10
if gates fail. Tests are the §12 pass/fail assertions, including the
mmap-counter proof that raw reads did not slow down.

---

## 16. Risks / follow-ups

- **Selective-query regression** is the top risk (§5.4/D4); the gate decides
  whether compression is enabled per table. Do not relax the gate to ship.
- **Row-count-site drift:** a new site that derives `len / width` after this
  design lands can silently misread compressed generations. Keep the R1
  helper the only public way to get physical rows and add the checklist test
  to review.
- **Decoded RAM** can exceed budget on many-partition workloads; LRU + policy
  bound it (§5.3), and raw partitions never allocate decoded buffers.
- **Codec determinism across dependency upgrades** requires the suite pin
  (D13); lax versioning would fence clusters spuriously after an upgrade.
- **`lz4_flex` dependency** is new to this tree; if CI rejects it, the LZ4 id
  becomes `RAW` until a vetted alternative lands — no correctness change.
- **Delivered since this design was written:** `COMPRESS TABLE` SQL
  (`src/sql/ts_syntax.rs`, `src/sql/exec.rs`, `tests/compression_sql.rs`,
  `scripts/check_compress_sql.py`), including the §6.1 auto-close of
  older-than-newest open partitions as a logged `ClosePartition` ahead
  of each kind-20 record (§8.2), so SQL-only clients can compress. The
  encoder itself still only ever encodes a `.closed` generation.
- **Deferred work:** range-scoped decode (§5.4), Gorilla/zstd tiers (§3.2),
  reopen-for-late-rows (§6.5 — late rows for a closed/compressed day are
  refused; see §6.5 for the send-to-a-newer-date / restore-a-pre-close-
  backup options), a standalone SQL `CLOSE` statement, the periodic
  background sweep/policy (§6.3) and seal/vacuum piggyback writer mode
  (§6.2), compressing the variable numeric tier (currently copied raw)
  and the shared symbol dictionary. Each needs its own design update
  before implementation.

---

## Appendix A — Example manifests

Compressed generation (mixed raw symbol and encoded timestamp/float):

```
C1 1 65536 274123 3 4f3a91c2
C 1 3 1 2192984 184322 7c1de090
C 2 4 1 1096492 241118 9a10fcc4
C 3 5 0 2192984 2077411 33d1b7ee
```

`.layout` v2 for the same generation:

```
v2 7 274123 1a2b3c4d 5e6f7081 0bb92c3f
```

Raw generation: no `.compression`, no `.cz`, `.layout` stays `v1 …` with
`codec_crc` conceptually 0.

## Appendix B — Glossary

- **Generation** — immutable set of column files in `gen-*` (or root for
  legacy gen 0), selected by `CURRENT` (`src/partition.rs:45`).
- **Manifest** — `.compression` file inside a generation; the only signal
  that its columns need decoding (I4).
- **Block** — 65,536-row self-contained encoded unit with its own CRC.
- **Codec suite / plan id** — frozen parameter set making encode deterministic
  and versioned (§3.3).
- **Decoded buffer** — owned `Vec<T>` cached in `Partition`, borrowed as `&[T]`
  by the existing kernels (§5.2).
- **Layout event** — any `CURRENT` flip with different row positions or
  representation (seal, vacuum, ALTER, compression); epoch-bumped, logged in
  replicated mode, descriptor-verified (§8).
- **Fence** — on descriptor/codec mismatch: apply nothing, halt seq, snapshot
  resync; never skip-and-continue (DELETE §8.4.5).

## Appendix C — Task 1 micro-benchmark (small-scale, debug profile)

`src/compress/tests.rs::bench_tick_data_decode_vs_copy` is a durable, honest
small-scale measurement, **not** a §12 gate. It builds `ROWS = 4 × 65_536 =
262_144` synthetic tick rows with a fixed PRNG seed: monotone nanosecond-like
timestamps (~100–500 ns apart), symbol ids from a set of 8, f64 prices in a
narrow 190.00–194.99 band (transported as raw bit patterns), sizes 1–100, and
1-bit side flags. For each column type it encodes several candidate codecs,
decodes with `decode_column_parallel` (rayon over 65,536-row blocks), verifies
**byte-identical** round-trip against the raw column, and times 8 repetitions
against a `copy_from_slice` baseline. Reproduce with `cargo test --all-features
--lib compress::tests::bench_tick_data_decode_vs_copy -- --nocapture`.

Representative output (Linux, `cargo test` **debug** profile; `ratio` =
container bytes / raw bytes):

```
type       codec             raw KiB     ratio    decode ms      copy ms   x copy
Timestamp  DELTA_BITPACK        2048     0.141       13.236        0.331    39.96
Timestamp  LZ4_BLOCK            2048     0.611       26.300        0.331    79.40
Timestamp  BITPACK_FOR          2048     0.391       19.253        0.331    58.13
Symbol     DICT_BITPACK         1024     0.094       11.880        0.085   139.10
Symbol     LZ4_BLOCK            1024     0.004        5.159        0.085    60.41
Symbol     BITPACK_FOR          1024     0.094        9.765        0.085   114.35
Float      LZ4_BLOCK            2048     0.426       24.072        0.254    94.75
Int        BITPACK_FOR          1024     0.219       11.884        0.121    97.98
Int        LZ4_BLOCK            1024     0.434       13.012        0.121   107.27
Bool       BITPACK_FOR           256     0.126        5.197        0.011   485.34
```

Honest reading:

- **The `ratio` column is meaningful** (profile-independent). The bit-packed
  codecs win where the design predicted: `DELTA_BITPACK` on monotone timestamps
  (0.141), `BITPACK_FOR` on narrow-range ints (0.219) and booleans (0.126), and
  `DICT_BITPACK` on a small symbol set (0.094). These clear the §12 "≥2× on at
  least 3 of 5 columns" space bar.
- **LZ4 is highly data-dependent.** On the 8-symbol column it is remarkable
  (0.004 — the repeated 4-byte ids compress almost entirely); on f64 prices it
  is the *weakest* candidate (0.426) because the low mantissa bits still carry
  entropy (≈2.3× only). This is why §3.2 says to try LZ4 per column and let the
  smallest payload win (§3.4), rather than assume one byte codec fits all
  types — and why LZ4 on Float is a codec "not worth using" for this data.
- **`decode ms` / `x copy` are NOT production numbers.** This ran the
  *unoptimized debug test profile*, so the bit loops are not auto-vectorised
  and decode measures 40–485× a memcpy; the absolute values vary run to run.
  The only honest conclusions are (a) decode is a real CPU pass, not free —
  hence the §12 gates demand parallel, block-based decode plus a raw fallback
  (§3.4, D1/D4), and (b) the relative codec ordering is informative. The 1B-row
  **release** harness (task 10, §12) is the only place to validate the ≤1.25×
  full-scan gate; these numbers neither prove nor disprove it.
- `CONST` is deliberately skipped where values vary (`encode_with_codec`
  returns an error); it only wins on all-equal/all-NULL blocks, which the
  synthetic tick data does not contain.

This micro-benchmark is the only compression measurement in this document.
Every other figure above is either cited from `BENCHMARKS.md` or a labelled
target to validate.
