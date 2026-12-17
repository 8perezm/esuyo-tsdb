# Durability round 2: INSERT throughput regression — measurement and fix

Branch `fix/durability`, round 2 (after the F1–F7 commit `f8a230b`).
All measurements on the Linux bench laptop (`agent@192.168.5.56`),
loopback only, under `~/bench/run/quiet`. "Old" =
`~/bench/review-int14/esuyo-server` (release). "New" = release build
of this branch after the round-2 fix. The previous worker's
`~/bench/run/esuyo-server-fixed` (md5 `d2d97352…`, 49,997,216 bytes)
is a **dev-profile (unoptimised) build**; the old binary is a
release build (30,820,912 bytes). Comparing them is not a valid A/B
(§1).

## 1. What the previous round measured vs. what is real

Previous round (sync client, 100k single-row INSERTs): standalone
4889/s → 2139/s (−56%), manual `replicas=1` 3546/s → 1045/s,
Raft 1533/s → 475/s. Re-measured here:

| Shape | Old (release) | Prev. "fixed" (dev build) | New (release, this round) |
|---|---|---|---|
| Standalone, case b (psycopg execute loop, autocommit), 50k | 4349/s | 1893/s (50k, quiet) | 4352/s (50k, pre-fix release of same tree) |
| Standalone, case b, 100k, A/B/A/B | 4473, 4436/s | — | 4424, 4393/s (−1%) |
| Standalone, case a (executemany), 50k | 98427/s | — | 96258/s (−2.2%) |
| Standalone, case c (raw pipeline, sync/1000), 50k | 72156/s | — | 75589/s (+4.8%) |
| Standalone, case d (raw, sync/row), 50k | 4747/s | — | 4758/s (+0.2%) |
| Manual `replicas=1`, sync client, 100k | 3543/s | 1045/s (prev. report) | 2413/s (−32%, F1 — §3) |
| Manual `replicas=1`, 8 sessions × 5000 sync | 10393/s | — | 5133/s (−51%, F1 — §3) |
| Raft 3-node, sync client, 100k | 1642/s | 475/s (prev. report) | 1600/s (−2.6%) |

Conclusion: on a like-for-like release A/B the F1–F7 changes do
**not** regress standalone or Raft single-row INSERT (≤1–3%). Most
of the reported −56%/−70% was the dev-vs-release profile mismatch.
Two real costs remain, both measured above: the inherent F1
follower-fsync cost (§3), and whole-filesystem `syncfs` stalls on
the writer path (§2, intermittent — a single `syncfs` was measured
at ~700 ms by the tiering worker after a large COPY; at idle it
costs ~0.1 ms and hides in averages).

## 2. The fix (this round)

1. **Periodic checkpoint is off the writer path.**
   `maybe_checkpoint_applied_locked` / `maybe_checkpoint_applied`
   (called after applies on the leader write paths) previously ran
   the whole checkpoint inline — every partition's `.checksums`
   CRC sweep plus `syncfs` — under the repl write lock. They now
   claim the throttle slot and spawn a detached thread
   (`Engine::spawn_throttled_checkpoint`, at most one in flight
   per `ReplState`): sample `applied_seq_now`, best-effort sidecar
   refresh, tree sync, then `mark_synced_to(sampled)`. Records
   applied after the sample are not certified by that sync. A
   failed step leaves the watermark lagging; the next claim
   retries. Apply-time durability checkpoints (schema epochs,
   DELETE/UPDATE commits, drop/rename) stay synchronous.
2. **`sync_filesystem` is now a bounded data-tree sync.** It
   fdatasyncs every regular file under the data root, then fsyncs
   directories deepest-first, instead of `syncfs`-ing the entire
   filesystem (which flushes unrelated processes' dirty pages on
   a shared host). Missing root/non-directory root still error;
   entries vanishing mid-walk (GC/seal races) are skipped;
   symlinks/non-regular files are skipped. Everything a
   checkpoint certifies lives under the root; WAL durability is
   still owned by `Wal`'s pre-ack fsyncs.
3. **Sidecar writes are shrink-safe under concurrency.**
   `crc32c_of_prefix` now errors on a short read instead of
   returning a CRC over fewer bytes than the recorded length,
   and `write_partition_checksums` refuses to publish when a
   column file shrank during the CRC (rollback racing the
   detached sweep). The detached checkpoint uses a best-effort
   whole-tree variant that skips changed/vanished partitions;
   recovery still prefix-verifies recorded bytes and the newer
   tail is length-reconciled/WAL-replayed exactly as before.

No durability guarantee the F1–F7 tests prove is weakened:
synchronous checkpoints still refresh sidecars before certifying,
`VERIFY TABLE`/`admin verify-data` are unchanged, F4 startup heal
is unchanged, and F1's replica wait-before-ack is unchanged.

### Syscalls per INSERT (strace -c, 5000 single-row INSERTs, standalone)

| Syscall | Old | New (this round) |
|---|---|---|
| `fdatasync` (WAL group commit) | 5003 (1.00/row) | 5003 (1.00/row) |
| `fsync` | 1035 | 1100 |
| `syncfs` | 5 | **0** |

No extra syscalls were added to the single-row autocommit INSERT
hot path; the periodic checkpoint's syncs now happen on the
detached thread and are bounded to the data tree.

## 3. The inherent F1 cost (documented, not removed)

With `--ack-mode replicas=1` the follower must fsync before ack
(F1). For a **synchronous** client that is one extra serialized
fsync per row on the ack chain: 3543/s → 2413/s (−32%). It does
not fully coalesce under concurrency either (8 sessions:
10393/s → 5133/s): the follower session reads one Entries frame,
appends, waits for the sync wave, applies and acks before reading
the next frame, so frames arriving from concurrent writers are
fsynced one wave at a time. Coalescing fix (not done this round):
drain all available frames (append them all, one
`wait_synced_through`, apply all, ack the latest) before waiting.
Until then, replicas=1 sync-client throughput is bounded by
~1 follower fsync per row.

Raft is unaffected beyond noise (1642 → 1600/s): its log store
already waited for fsync before acking entries on the old binary.

## 4. Not done / not re-proven this round

- **Raft failed-stop on torn WAL catch-up — root-caused, not
  fixed.** Live repro on the retained tree
  `~/bench/run/hr/work-raftpl-fixed/recon6` (copy it, start the
  three nodes on their recorded ports, `SHOW esuyo_status` on
  node 3): node 3 is in raft failed-stop with
  `raft_failed=when Write Apply(index 18): replication log gap:
  Append to "t" partition 2026.12.11 start_row=200 ahead of
  current rows=150`. Its WAL holds entries 1..19 but its column
  files were power-loss-truncated to 150 rows; the appends that
  wrote rows 150–200 are below the synced floor, so startup
  replay skips them, and the state-machine apply of entry 18
  gaps. Because the follower's log *claims* entries 18–19, the
  leader never backtracks. Fix (designed, not implemented):
  during startup replay, validate positional consistency of
  below-floor appends against physical rows; at the first append
  whose end exceeds physical rows, truncate the partition to
  that append's `start_row`, `truncate_after(prev_seq)` in the
  WAL, and reset applied/synced watermarks below it, so the
  leader re-sends from there. Same shape on recon8/recon9.
  Proof command once implemented:
  `ESUYO_BIN=<new> python3 ~/bench/run/hr/raft_powerloss.py
  --shim ~/bench/run/hr/shim.so --cuts 30` (all cuts converge),
  plus the recon6 restart above healing node 3.
- **COPY 5M-row A/B**: not run this round (time); standalone
  INSERT shapes above are the regression surface in question.
- **Harness re-runs** (kill9/eio/bitrot/powerloss on the new
  binary): see the round-2 branch report for exactly which ran;
  the unit tests below are the durable coverage added here.

## 5. Tests added

- `throttled_checkpoint_runs_detached_and_advances_watermark`
  (apply.rs): claim returns without blocking; detached worker
  writes the sidecar and advances persisted `synced_seq` to the
  sampled seq.
- `sync_filesystem_syncs_bounded_tree` (apply.rs): nested tree +
  symlink syncs OK; missing/non-directory root errors.
- `crc32c_of_prefix_errors_on_short_file` (partition.rs): short
  read errors instead of certifying a wrong length.
