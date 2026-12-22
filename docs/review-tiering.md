# Adversarial review: storage tiering (`feat/tiering`)

Scope: crash safety, concurrency with INSERT/query, slow-tier reads, policy/path
safety, replication and performance of storage tiering. Product source and
tests were **not** modified. All server reproductions ran on
`agent@192.168.5.56` under `~/bench` against the debug `esuyo-server` built
from this worktree (default features + `fault-inject`). Harness:
`scripts/review_tiering/tiering_review.py` (cases `missing`, `path`, `policy`,
`reads`, `concurrency`, `replication`, `pingpong`, `enospc`, `stale_pin`, and a
`crash` case that could not be run — see Limitations).

Repro command shape:

```
# on agent@192.168.5.56, from ~/bench/wt-review-tiering/scripts/review_tiering
export PYTHONPATH=$HOME/bench/pyclient
timeout 140 python3 tiering_review.py --bin ~/bench/wt-review-tiering/target/debug/esuyo-server \
  --work ~/bench/wt-review-tiering/work-<case> --case <case>
```

---

## HIGH

### H1. Concurrent INSERT during MOVE corrupts partition column files (data loss)

**Verified repro:** `--case concurrency` (INSERT thread on `2026-12-11` while a
separate connection alternates `MOVE PARTITION '2026-12-11' TO TIER warm/hot`,
repeated twice).

Observed:
```
psycopg.errors.InternalError_: corrupt column file: column "px" has 3466 rows but earlier columns have 3467
```
On-disk state after failure (`location=hot`):
```
hot/2026.12.11/trades/ts   27736 bytes   (3467 rows)
hot/2026.12.11/trades/px   27728 bytes   (3466 rows)
hot/2026.12.11/trades/qty  27728 bytes   (3466 rows)
```
The server's own post-move final `SELECT COUNT(*)` fails; acked rows are not
recoverable from the torn column. Reproduced on two separate runs.

**Cause (code-reasoned):** the move holds the writer fence, flushes cached
writers, copies the source directory and switches the location, but a
concurrent `Table` writer can still compute a path from the old location /
re-create a column append after the copy snapshot (path is derived in
`partition_path` / `append_inner`, `src/table.rs:878,1675`, outside the move
fence; `check_appendable` → `append_inner` is not atomic with the location
switch). Append lands in the source tier after the source was deleted or
copied, and/or the per-column append loop is split across a move.

**Expected:** concurrent INSERTs must be serialized with MOVE (either block
until the move completes and append to the new tier, or fail cleanly before
acknowledgement). Every acknowledged row must remain queryable after any
interleaving; no append may write into a source tier that is being
replaced/deleted.

---

### H2. Replication apply of DELETE/UPDATE hardcodes the hot root; follower is poisoned when the partition is tiered

**Verified repro:** `--case replication` (leader+follower, `2026-12-11` moved
to `warm` on both sides, then `DELETE FROM trades WHERE qty % 7 = 0` on the
leader).

Observed on the leader:
```
SerializationFailure: outcome unknown: apply failed (io error: No such file or directory (os error 2));
outcome unknown: record seq 7 retained unapplied in WAL order; node poisoned until restart;
re-read and reconcile after restart
```

**Cause:** `src/repl/apply.rs:2044` (`DeleteCommit`) and
`src/repl/apply.rs:2229` (`UpdateCommit`) compute
`let part_root = root.join(part.date.to_string()).join(handle.name());`
instead of using the tier registry (`tier_root_of_date(date)`). Other apply
paths were made tier-aware; these two were missed. The partition is in
`warm`, so `hot/<date>/<table>` does not exist.

**Expected:** apply must resolve the partition root through the tier registry
(or reject tiered partitions explicitly with a clear error, not ENOENT), so
DELETE/UPDATE replication works with tiered partitions and does not poison
the replica.

---

### H3. `SET TIER POLICY` and `SHOW TIERS` over pgwire never reach the tier engine: SET is a silent no-op, SHOW errors

**Verified repro:** `--case policy` and `scripts/review_tiering/debug_show.py`.

Observed over pgwire:
```
SHOW TIERS -> ERR unrecognized configuration parameter "tiers"
SET TIER POLICY warm AFTER '1 days' -> []           # empty command tag, "success"
policy file False                                   # .tier-policy not written
(no moves occur; pg_tier_partitions shows all partitions still hot)
```
**Cause:** `src/pg/mod.rs` `classify()` (`:1362`) routes every `SET`/`SHOW`
statement to `SessionCmd::Set`/`Show` before the SQL engine runs
`Engine::try_tier_statement` (`src/sql/mod.rs:1363,1500`). `SET` stores an
unknown parameter `tier` (accepted) and `SHOW tiers` is treated as an unknown
GUC. The engine-level API tests bypass pgwire, so they don't catch this.

**Expected:** `SET TIER POLICY ...` and `SHOW TIERS` (and other tier
statements handled by `try_tier_statement`) must be forwarded to the engine
when the session command classifier doesn't recognize a PostgreSQL GUC.

---

### H4. Missing/unmounted tier root is recreated and written to by MOVE; `free_bytes` safety guard is disabled on statvfs failure

**Verified repro:** `--case missing` (move `warm` root directory away while
server is live, then `MOVE PARTITION '2026-12-12' TO TIER warm`).

Observed:
- Boot with a recorded missing tier root (started without `--tier` flags) is
  refused (`rc=1`, refusal message in log) — good.
- Runtime query on a partition whose live tier root vanished gives a
  misleading corruption error:
  ```
  corrupt column file: visible rows 100 exceed physical rows 0 for partition 2026.12.11
  ```
- Moving a *hot* partition to the now-missing warm root **succeeds**:
  `move with missing dest root: result=ok recreated=True` — the server
  recreates `warm/2026.12.12` under the underlying filesystem (where the
  mountpoint used to be), copies rows there, and deletes the hot source.

**Cause:** `free_bytes` (`src/tiering.rs:116`) returns `u64::MAX` when
`statvfs` fails (e.g. unmounted path), so the disk-full pre-check
(`free < needed`, `:1080`) is skipped; `copy_tree_rate_limited`
(`src/tiering.rs:1508`) does `fs::create_dir_all(dst)` which recreates the
missing path on the parent filesystem. There is no explicit check that the
tier root exists / is a mountpoint.

**Expected:** A missing tier root should be a hard error for reads and moves
(clear "tier root unavailable/missing" error, no writes). `free_bytes` should
return an error (or 0/unknown treated as failure) rather than `u64::MAX`, and a
destination root must exist before staging is created. The query error for a
missing tier should identify the missing tier root rather than claiming the
column files are corrupt.

---

## MEDIUM

### M1. Relative tier roots are accepted and persisted verbatim; resolution depends on server process cwd

**Verified repro:** `--case path` (relative section) and
`scripts/review_tiering/debug_pol.py rel` / `debug_rel2.py`.

Observed:
- `--tier warm=relwarm` is accepted; `.tiers` contains `warm\trelwarm`;
  `.tier-locations` persists `2026.12.11\twarm`.
- Server started in `cwdA` creates/moves data to `cwdA/relwarm/2026.12.11`.
- Restarting the same data directory from `cwdB` (where `relwarm` exists)
  makes the server access/create `cwdB/relwarm/2026.12.11/trades/...` (strace
  shows `mkdir`, `.schema.tmp` rename and column files created under cwdB)
  even though the moved live copy lives under `cwdA`; the query still returned
  30 rows in this run, but path resolution clearly depends on the process cwd.

**Expected:** Tier roots should be required to be absolute (or resolved to
absolute once at registration and persisted absolute), and must not change
meaning when the server is restarted from another working directory.

### M2. Symlink escape bypasses the tier-overlap safety check

**Verified repro:** `--case path` (symlink section): `--tier warm=<link-to-hot>/warm`
where `link` points at the hot root and `warm` does not yet exist.

Observed: `symlink_escape_accepted: True`, `move: ok`,
`symlink_escape_created_inside_hot: True` — the server created `hot/warm`
and moved partition data into it, placing one tier root inside another.

**Cause:** `is_within` (`src/tiering.rs:347`) is a lexical `path.starts_with(root)`;
`canonical_or_absolute` only resolves existing path components, and the final
component (`warm`) does not exist yet, so the canonical parent symlink is not
resolved before comparison/creation.

**Expected:** Resolve the deepest existing ancestor with `canonicalize` and
append remaining components before testing containment, reject symlinked
roots/nested roots, and re-check after creation.

### M3. MOVE loses source file/directory permissions

**Verified repro:** `--case path` (permissions section).

Observed: column/schema files `0o600` before move → `0o664` after; partition
directories `0o700` → `0o775` (after move; on-disk `warm/.../trades` files
`-rw-rw-r--`, dirs `drwxrwxr-x`). `copy_tree_rate_limited` creates files with
`OpenOptions::create` (default 0666 under umask) and dirs with default
permissions, without copying mode bits.

**Expected:** Preserve source permissions (or set restrictive 0600/0700 as
appropriate) when copying across tiers; at minimum don't broaden 0600 data
files to group/other-readable.

### M4. Rapid MOVE/query ping-pong returns bare ENOENT move errors

**Verified repro:** `--case pingpong` (4 concurrent readers querying while a
single thread alternates `MOVE PARTITION '2026-12-11' TO TIER warm/hot`, 300
moves).

Observed:
```
pingpong: read_errors=0 bad=0 move_errors=['io error: No such file or directory (os error 2)'] digest_ok=True stray=0
```
No data corruption or wrong reads were observed (digest preserved), but a
move failed with an unexplained `os error 2` while readers were active
(probably source tree was already being / had been removed, or destination
check raced with a deferred delete). A caller sees a raw I/O error for a
retryable concurrency race; the move should either wait for readers or report
a clear retryable conflict. (A separate 1027-read-error sample was seen in an
earlier run, not captured with full error text.)

### M5. Failed copy leaves BEGIN journal and `.tier-staging` files until restart

**Verified repro:** `--case enospc` (server started with `RLIMIT_FSIZE=400 KiB`,
MOVE a >400 KiB column).

Observed after failed move:
```
enospc mid-copy: error='io error: File too large (os error 27)' journal_left=True staging_files=5
```
Location and data were unchanged; on restart the BEGIN journal was rolled
back, staging cleaned, and a subsequent MOVE succeeded. However, until
restart the failed move leaves `.tier-move-2026.12.11.journal` and partial
staging files behind; a retry without restart would overwrite the per-date
journal/staging and leak the old staging tree.

**Expected:** On copy/publish failure, remove the partial staging directory
and journal synchronously (or clean stale staging from prior attempts on
retry).

### M6. Move journal overwritten by a second MOVE; stale pending-delete source can survive / block later moves

**Code-reasoned** (`src/tiering.rs:1041,1088,1133,1241`). There is one
per-date journal `.tier-move-<date>.journal`. `move_date` handles an existing
destination only when the *current* journal says `COMMIT` from the target
tier (`journal_pending_commit_from`), and `move_date_inner` writes a fresh
`BEGIN` journal that overwrites any prior journal for that date. If a source
copy was left pending deletion (readers still pinning the old tier after a
committed move) and another move for the same date is started, the old
pending source/journal is forgotten; `cleanup_pending_source` deletes any
non-live tier directory for the date with zero pins without checking a
journal. This can leave duplicate date copies across tiers, or cause a later
move-back to fail with `destination ... already exists`, or delete an
operator-placed copy in another configured tier. Needs serialization per date
and a per-move/unique staging/journal identity.

### M7. `switch_location` failure drops the previous placement instead of restoring it

**Code-reasoned** (`src/tiering.rs:845`): on `persist_locations` error the
in-memory map does `locations.remove(&date)` after having inserted the new
tier. If the date was previously in `warm`/`cold`, memory now falls back to
hot while disk still records the old tier (or write failed mid-way) — a
read-path/placement inconsistency after a durable-write failure during
COMMIT. Expected: restore the previous tier value on failure.

### M8. `Table::partition` opens path/schema before pinning the tier

**Code-reasoned** (`src/table.rs:2360-2389`): `partition()` resolves `path`
(`partition_path(date)`) and opens/reads the schema, then calls
`registry.pin_current(date)` (line 2388). Between resolving the path and
obtaining the pin, a concurrent MOVE can copy+switch+delete the source
directory; the partition then opens the stale path (ENOENT, or reads a
pending-delete copy while the mover thinks pins are zero and removes it) and
the pin may refer to the new tier while the open file handles are for the old
one. Expected: resolve and pin atomically (retry if the location epoch changed
between path resolution and pin).

### M9. Snapshot/backup interactions with tier state are incomplete

**Code-reasoned** (`src/repl/snapshot.rs`, `src/tiering.rs:320`):
- `is_tier_state_rel` excludes `.tiers`, `.tier-locations`, `.tier-policy`,
  `.tier-move-*` and temp files, but **not** `.tier-staging`; a snapshot/backup
  walking tier roots while a move is in progress can capture `.tier-staging/...`
  as ordinary files (under a canonical rel that has no date prefix? or nested).
- `create_snapshot` builds the file list from `tier_locations` and walks tier
  roots without taking a tier-registry pin/fence; a concurrent MOVE can
  switch locations and delete the source mid-walk, yielding a missing-file
  snapshot failure or inconsistent capture.
- Stale hot copy exclusion (`snapshot.rs:611`) only skips hot dirs for dates
  present in the sampled `tier_locations`; a date moved after the map snapshot
  is not filtered.
Expected: snapshot should pin/fence tier moves (or take a consistent tier
epoch snapshot) and exclude `.tier-staging`.

### M10. Tier-unaware paths remain in COPY fsync and tx abort cleanup

**Code-reasoned:**
- `src/sql/exec.rs:10828`: COPY chunk fsync computes
  `root.join(part.date.to_string()).join(&self.table)` instead of the
  partition's tier-aware path (the analogous path at `:11036` was fixed).
  With a tiered partition the fsync targets a non-existent hot path (or the
  wrong directory).
- `src/sql/tx.rs:1420-1421`: abort staging cleanup uses
  `root.join(date).join(&table)`, so tiered partitions' `.seg-*` staging files
  are not removed on abort (orphan staging left in the warm/cold tier).
Expected: both must resolve the table's tier-aware partition root.

### M11. Background seal handle lookup assumes hot layout

**Code-reasoned** (`src/bg_seal.rs:199-204`): `lookup_handle(part_root)` derives
the registry key as `engine_root.join(table_name)` from the partition path
(`<root>/<date>/<table>` → `<root>/<table>`). For a partition in a warm/cold
tier root, `engine_root` is the tier root, so the key differs from the one
registered with the engine data root; the live handle lookup misses (falls
back to opening on disk, losing in-memory handle coordination; also
`date_root_on_disk`/wait paths read the disk tier files). Expected: register
handles keyed by data root + table, or resolve the tier for the partition.

### M12. `1970.01.01` internal schema-stamp directory is exposed and moved like a partition

**Verified** in `--case policy` output: `SHOW TIERS`/`pg_tier_partitions`
includes `1970.01.01` (`tiers: {..., '1970.01.01': 'hot'}`), and
`MOVE PARTITIONS OLDER THAN ... TO TIER warm` lists/moves it as a normal date
(observed in policy/engine runs). It is an internal metadata directory, not a
partition; exposing it to tier policy risks moving internal schema state out
of hot. Expected: exclude the schema-stamp sentinel date from listing,
policy, and explicit MOVE.

### M13. `MOVE PARTITIONS OLDER THAN ... TO TIER <unknown>` succeeds when no dates match

**Verified** (`--case policy`): `unknown tier empty move: NO ERROR` — the
tier name is validated only inside the per-date loop, so an empty selection
silently accepts a typo/nonexistent tier. Expected: validate the target tier
before selecting dates.

### M14. Snapshots/limits and policy time details (LOW/MED)

- Policy age computation uses UTC date (`today_date`, `src/tiering.rs:1585`)
  rather than the session timezone (`SET timezone`); cutoff behavior may
  differ from user expectation around local-date boundaries.
- `copy_tree_rate_limited` (`src/tiering.rs:1508`) only yields to active
  INSERTs in the `else` branch (rate == 0); with `rate > 0` it sleeps but
  never checks `inserts_active()`, contradicting the doc comment "always
  yields while INSERT streams are active".
- `cleanup_pending_source` deletes non-live tier dirs for a date with zero
  pins without verifying a journal/ownership; could remove an operator copy
  or a not-yet-recorded destination copy.

---

## LOW

### L1. Symlink inside a partition is refused (good), but error wording/cleanup

`--case path` symlink-inside-partition produced
`io error: unsupported special file .../trades/evil in tier move source`
and source was retained — correct rejection. No action needed beyond noting
it aborts the whole move (staging left until recovery, same as M5).

### L2. Source deletion while running gives misleading errors / writer cache masks loss on graceful stop

`--case missing`: deleting `hot/2026.12.11` under a running server yields
`corrupt column file` on query; MOVE reports a clear
`replication error: tiering: partition 2026.12.11 has no directory in tier "hot"`.
After deleting the directory and then *gracefully stopping* the server (whose
writer cache still held rows), restarting and querying returned 100 rows (the
stop path recreated/wrote the cached files). This is not a crash-safety
guarantee: a crash instead of graceful stop would lose those rows; the read
path's "corrupt" error for a missing partition directory should say the
directory is missing.

---

## What was verified to work (no defect found)

- **Read correctness** (`--case reads`): 18 query shapes (GROUP BY,
  SAMPLE BY/FILL, LATEST ON, ASOF/WINDOW JOIN, tombstones, UPDATE overlays,
  keyed table, SEAL, index) gave identical results before/after MOVE to warm
  and after reopen+move-back (`diffs=0`; 376 rows comparison on reopen).
  `COMPRESS TABLE FOR DATE '2026.12.11'` was refused because it was the newest
  open partition (expected refusal with explanatory message).
- **Boot with missing recorded tier root** is refused (`rc=1`).
- **Overlap validation for existing paths** (`hot-sub`, `hot-itself`,
  `parent-of-hot`, `dup-roots`) rejected (`rc=1`); bad tier names and
  reserved `hot` rejected (`rc=2`).
- **ENOSPC/EFBIG mid-copy** (with restart recovery): source location/data
  unchanged after failure, BEGIN journal rolled back on restart, retry MOVE
  succeeded, no stray state after recovery.
- **Ping-pong read workload** (`--case pingpong`): no wrong read results,
  digest preserved (modulo the MOVE ENOENT in M4).
- **Deferred-pin COPY test** (`--case stale_pin`) was inconclusive: MOVE
  completed in 0.05s and removed the hot source while a `COPY TO STDOUT`
  cursor had read one row; server-side COPY buffering likely released the
  reader pin before the move, so this did not exercise the deferred-delete
  path. No `move_date` journal/pin race was proven live.

---

## Limitations / not completed

- **Deterministic crash-injection (`crash` case) was not run.** The
  instrumented `esuyo-server` build (scratch copy patched with
  `ESUYO_TEST_KILL_AT` via `scripts/review_tiering/instrument_patch.py`) never
  got a cargo slot: two lead jobs held the two-slot wrapper for the whole
  review window (`cargo test --all-features --no-fail-fast`, `cargo clippy
  --all-features --all-targets`). The queued targeting build was cancelled and
  its target dir removed. Crash recovery is therefore reasoned from code and
  only the ENOSPC + restart rollback path was tested.
- **Full test suite / clippy / fmt gates were not run** (same cargo slot
  contention; no product files were edited).
- **Performance benchmarks were not run** (5M-row aggregate comparison main
  vs branch, `~/bench/run/quiet`, pin/lookup overhead). No perf claims.
- **Replication** case tested only the tiered DELETE path and reproduced H2;
  UPDATE apply shares the same bug by code inspection but was not separately
  reproduced. Snapshot/backup replication interactions are code-reasoned (M9),
  not executed.
- **Policy timing** was tested via engine/API and direct file checks; the
  pgwire path is broken per H3. Policy age/timezone edge cases were not
  exhaustively tested.
- The harness's debug helper scripts (`debug_pol.py`, `debug_show.py`,
  `debug_rel2.py`) are included as repro aids; `debug_rel2.py` requires
  `strace` on the test host.
- Some earlier exploratory runs (an initial concurrency pingpong sample with
  1027 read errors; an initial missing-root run) were not re-captured with
  full output and are cited only as observations, not as standalone claims.
