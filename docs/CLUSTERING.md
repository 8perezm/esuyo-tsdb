# Symbol-clustered ("parted") partitions (Phase 7a)

A table declared with `CLUSTER BY (sym)` stores each *sealed* daily
partition sorted by `(sym, ts)` instead of by `ts` alone, with a small
index (`.parted`) mapping each symbol id to its contiguous row slice.
Per-symbol queries then seek into one slice instead of gathering rows
scattered across the whole partition. The newest (open) partition
always stays ts-ordered and append-only, so ingest is never blocked by
clustering work.

## Declaring and sealing

```sql
CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)
  CLUSTER BY (sym);

SEAL TABLE trades;                              -- all partitions
SEAL TABLE trades FOR DATE '2026-01-02';        -- one partition
```

- `CLUSTER BY` takes exactly one column, which must exist and be of
  type `SYMBOL` (validated at `CREATE` time; anything else is an
  error). The choice is persisted per table in
  `<data-root>/<table>.cluster` and in each partition's `.attrs`
  (`cluster <col>` line), and is restored on reopen/discovery.
- Rust API: `Database::create_table_with_options(.., Some("sym"))`,
  `Table::seal_partition(date)`, `Table::close_partition(date)`,
  `Engine`-level sealing used by SQL/`SEAL TABLE`.
- Automatic triggers (no explicit action needed):
  - the first append to a *newer* date seals older unsealed, unclosed
    partitions of the table (best-effort: seal errors never block the
    append). On a standalone engine this is a local seal; on a
    replicated leader (manual or Raft) the seal is logged as a
    `SealPartition` record before or after the append batch and applied
    by every node, so layouts cannot diverge and `DELETE` on a
    `CLUSTER BY` table works in Raft mode too. Followers never seal
    locally;
  - closing a partition via the Rust API (`Table::close_partition`)
    seals it first when the table is clustered, then writes
    `.closed`. (There is no `CLOSE TABLE` SQL statement; `SEAL TABLE`
    above is the SQL surface. `COMPRESS TABLE` also closes
    older-than-newest open partitions itself — a logged
    `ClosePartition` on a replicated leader — before compressing them;
    the newest open day is refused/skipped.)
- Offline converter (server stopped, or any time no writer is active
  on the table; see Limitations):

  ```sh
  ./target/release/esuyo-server admin cluster <data-dir> --table trades [--column sym]
  ```

  (after `cargo build --release --bin esuyo-server`)

  Without `--column` it uses the persisted `<table>.cluster` config,
  else `sym`. Library equivalent:
  `esuyo_tsdb::cluster::seal_table_dir(data_root, table, column)`.
  The converter is crash-safe and idempotent and prints per-partition
  throughput. `bench_1b gen --clustered` generates already-clustered
  datasets directly.

## On-disk layout

Sealing rewrites the partition into a new *generation* directory and
flips an atomic marker:

```text
<root>/<YYYY.MM.DD>/<table>/
  .schema  .attrs (incl. `cluster <col>`)  .closed (if closed)
  CURRENT                    -- text: live generation name, e.g. gen-000001
  gen-000001/                -- live: column files, <col>.parted
  gen-000000/                -- superseded (removed best-effort; see below)
  .seal-tmp-gen-000002/      -- transient seal workdir (recovery cleans up)
<root>/<table>.cluster       -- persisted CLUSTER BY column for the table
```

- With no `CURRENT` file the legacy layout (column files at the
  partition root) is generation 0 and keeps working unchanged.
- `.attrs`, `.schema`, `.closed` and `CURRENT` stay at the partition
  root; column files and `.parted` live in the live generation
  directory. Sealing does not copy `.gidx` files into the new
  generation (the parted slices are the index; a grouped index is
  rebuilt lazily in memory only if a generic path asks), and
  `bench_1b gen --clustered` correspondingly skips persisting one.
  `Partition::storage_dir` resolves the live
  generation at open; a snapshot clone taken before a seal flip keeps
  reading the old generation.
- Seal procedure: compute the permutation, write permuted columns to
  a `.seal-tmp-gen-*` directory, fsync, write `.parted`, rename to
  `gen-NNNNNN`, then flip `CURRENT` (temp file + fsync + rename —
  this rename is the atomic commit point). Readers therefore see
  either the whole old layout or the whole new one, never a mix.
  Recovery removes leftover `.seal-tmp-*` directories and superseded
  generations, and discards invalid `.gidx`/`.parted` files.
- The permutation is the total order `(sym_id, ts, old_position)`
  with NULL symbols last, so sealed column bytes and `.parted` bytes
  are **byte-identical across nodes and processes** for the same
  inputs (asserted in tests for standalone seals and for
  leader/replica replication). The generation *number* (directory
  name only) depends on seal history.
- Sealing is **streaming** (Phase 7d item 2, fixing peak-RSS Bug
  #19): the offline/server seal path (`compute_perm_streaming` in
  `src/cluster.rs`) memory-maps one column at a time (dropping each
  mmap after use), builds the symbol ordering with a two-pass
  stable counting sort by symbol id, and sorts each slice by
  `(ts, old_pos)` only when the ts column is not already globally
  ascending. Peak seal memory is therefore O(rows) small integers
  plus one column mmap, not whole-partition materialisation: on
  this laptop a 100M-row day sealed at **peak RSS 1,158 MB,
  8.15M rows/s** (target was ≤ ~1.2GB at ≥5M rows/s), with sealed
  sums/counts matching the generation checks. Output bytes are
  identical to the previous in-memory algorithm (differential
  tests against `compute_perm`, including tail re-seal, in
  `cluster::tests`); the in-memory catalog seal path still uses
  `compute_perm`. Because the total order is unchanged, sealed
  generations remain byte-identical across nodes and re-seals.
  Phase 7f refinement: the SQL `SEAL TABLE` disk path now also
  invalidates the partition's cached template *before* sealing —
  on a scan-warmed server the cached column mmaps + grouped
  indexes stayed resident while the seal re-mmap'd the same files,
  double-counting resident pages toward peak RSS (WSL 20M-row
  clustered table: warm-scan SQL seal VmHWM 746,660 kB before vs
  503,636 kB after — the seal adds ~0 MB over the warm watermark —
  with byte-identical sealed output; see `BENCHMARKS.md`).
- `.parted` format (`src/attributes.rs`): magic `ESUYOPD1`, 64-byte
  header (format version 1, body row count, symbol count), then
  `num_symbols + 2` little-endian `u64` offsets: slice `i` is
  `offsets[i]..offsets[i+1]`; slot `num_symbols` is the NULL slice;
  the last offset is the body row count. Size is proportional to the
  symbol count (8 bytes/symbol), so 1M symbols cost ~8 MB.
  `PartedIndex::load` validates the exact file length, monotonicity
  and bounds against the header; a present-but-invalid `.parted` is
  `Error::CorruptColumnFile`, never a panic, and no input-derived
  offset is trusted without a bounds check.

## Late data (tail segment)

Appends to an already-sealed partition are not rewritten in place.
They extend the same generation's column files after the sealed
body; `.parted` describes only the body, and rows
`[body_rows, total_rows)` form a ts-ordered **tail segment**.
Parted-aware scans union slice ranges with tail rows passing the
query predicates; generic scans see all rows unchanged. The next
seal merges body + tail into a fresh body. Closed (`.closed`)
partitions still reject appends entirely. There is no path in which
late data produces wrong results — only, at worst, a slower scan
(fast paths that require an empty tail decline to the generic path;
see below).

## Executor behaviour on parted partitions

The executor engages parted paths automatically when a partition has
a valid `.parted` index for the cluster column (offline-converted
partitions qualify even without table-level `CLUSTER BY` config):

| shape | parted strategy |
|---|---|
| `cluster_col = const` / `IN (..)` | per-symbol slice ranges; per-slice binary search when a ts window is present; tail rows filtered and unioned |
| ts-window only, fully sealed body | per-slice ranges over all slices (contiguous scan, no gather) |
| `GROUP BY sym[, bucket]` | slices are already grouped: dense accumulator slots per symbol id (≤ ~1M ids), no hashing; `sym × bucket` dense when the product fits the dense budget |
| `SAMPLE BY .. BY sym` (no `FILL`) | per-slice bucketing in parallel over symbols; a `sym =`/`IN` conjunct restricts the slices touched; requires an empty tail, else the streaming path. When every WHERE conjunct is discharged by pruning/slice selection, a direct typed-slice kernel gallops bucket boundaries and aggregates each run without per-chunk chunk-building or per-row dispatch (Phase 7c); anything else keeps the fused masked path |
| `LATEST ON ts PARTITION BY sym` | seek to each slice's tail (walk backwards within the slice, mask-aware) |
| `ORDER BY ts DESC LIMIT k` | top-k trim per segment with boundary-tie extension, slice tails for parted full scans |
| windows `PARTITION BY sym ORDER BY ts` | per-slice ranges in storage order |
| `ASOF JOIN` with clustered right side | per-symbol slice merge/gallop via binary search (no global sort, no `O(n·m)`); requires an empty tail, else the materialised fallback |

Unclustered partitions keep their existing paths (grouped index with
mmap-backed positions, ts-sorted streaming, gallop-advanced ASOF
cursors over sorted+gidx right sides — see BENCHMARKS.md Phase 7a
notes for the B1–B4 fixes that also apply to the plain layout).

Phase 7c executor notes (same guarantees, faster plumbing):

- Parted attribute selection only opens the `ts` column when a ts
  bound actually needs it; symbol-only and unfiltered scans on
  sealed partitions no longer fault in an unreferenced column.
- ASOF gallop cursors are eligible when left times are
  nondecreasing *per symbol* (a clustered left side is
  symbol-grouped, so its times reset between groups) and the left
  side is dense enough (≥16 keyed rows per distinct symbol) for a
  cursor to amortise; sparser shapes keep per-row binary search,
  which then examines fewer right rows. Parted right slices also
  range-skip when their first ts is already past the bound.
- Point lookups use a cached partition-date listing (invalidated
  on appends/seals) and skip snapshot revalidation for closed
  partitions, whose generations cannot change.

Ordering guarantees are unchanged: queries without `ORDER BY` have
unspecified row order on any layout; `ORDER BY`, `SAMPLE BY`,
`LATEST ON`, windows and `ASOF` results are deterministic as
documented there. One observable difference: floating-point
summation order may differ between layouts (slices accumulate in a
different order), so last-bit differences in float aggregates are
possible even though row sets are identical.

## Replication and snapshots

Sealing is a replicated state-machine command:

- New record kind `SealPartition` (kind byte **9**, payload
  `[table][date]`, same shape as `ClosePartition`). `SEAL TABLE t`
  without `FOR DATE` enumerates the leader's partition dates and
  logs one `SealPartition` entry per date; `FOR DATE` logs one.
  Sealing is applied synchronously; the deterministic permutation
  makes apply byte-identical and idempotent on every node (missing
  table/partition applies as a no-op).
- `CreateTable` (kind 3) gains a trailing optional `cluster_by`
  field (flag byte + name). Old logs without the trailing bytes
  decode as `None`, so pre-Phase-7a logs remain readable; the column
  is validated to exist and be `SYMBOL` at encode and decode.
- Because every layout flip is a log entry, `DELETE` works on
  `CLUSTER BY` tables in manual mode and Raft mode: the leader's
  row positions name the same rows on each applier. A node whose
  layout still differs (pre-upgrade data or an offline tool) is
  fenced at apply and heals by installing a leader snapshot.
- Snapshots copy the whole data tree (`CURRENT`, generation dirs,
  `.parted`, `<table>.cluster` included), so a snapshot-installed
  replica comes up clustered exactly as the source. Sealing holds
  the repl write gate, so a snapshot copy never observes a
  half-sealed partition (transient `.seal-tmp-*` dirs are excluded
  by construction and cleaned by recovery).

Trade-off to know: replica apply is synchronous, so a seal's rewrite
cost is paid on the apply path of every node (measured ~6.5–7.8M
rows/s per 50M-row partition on the development laptop). Sealing is
infrequent (daily partitions), but a `SEAL TABLE` over many large
partitions will visibly stall following/applies while it runs.

## Limitations

- Exactly one `SYMBOL` column may be the cluster column.
- **Single-writer assumption** (unchanged from the storage engine):
  seal through the owning engine/handle, or run the offline converter
  with the server stopped. A `Table` writer handle opened *before*
  another handle seals the same partition would keep appending to the
  superseded generation; the engine's own handles drop+sync the
  date's writer before sealing.
- Fast paths requiring an empty tail (`SAMPLE BY` parted, parted
  `ASOF`, parted `LATEST ON` seek) decline to the next-best correct
  path while late data sits in the tail; they re-engage after the
  next seal.
- On Windows, superseded generation files still mmap'd by a live
  reader may resist deletion; orphans are removed best-effort during
  sealing and cleaned up by recovery at open.
- `SAMPLE BY ... FILL (...)` does not use the parted path (streaming
  fallback); semantics are identical.

## Tests

- `tests/cluster_storage.rs` (seal/tail/determinism/corruption)
- `tests/cluster_crash.rs` (fault injection at every seal checkpoint)
- `tests/cluster_sql.rs` (SQL surface on both backends incl. SAMPLE
  BY/LATEST ON/ASOF, the dates-cache/closed fast path, and
  no-`ts`-open column pruning on sealed partitions)
- `tests/layout_differential.rs` (fixed query battery over
  {memory, disk} × {ts-ordered, clustered+sealed} against the
  {memory, ts-ordered} reference, plus a ≥5,000-case randomized
  differential of plain vs clustered+sealed in-memory engines)
- `tests/bench_1b_gen.rs` (generator core for `examples/bench_1b.rs`,
  included directly; CLI validation: `--help`/unknown arguments
  rejected, clustered gen seals without a redundant `sym.gidx`)
- `tests/repl_replication.rs::seal_replicates_byte_identical`
  (leader/replica byte-identical sealed files)
