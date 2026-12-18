# Raft failed-stop on snapshot ENOENT (`channel closed`) — cause and fix

## Symptom

A node permanently rejects writes with
`raft fatal on write (channel closed)` (SQLSTATE 25006 forever until
restart), even though the node process is alive. First seen in the
main2 600 s mixed-load probe (1,119,846 such errors,
`docs/review-perf8.md` §6).

## Root cause

`channel closed` is the *symptom*, not the cause. The client-write
bridge awaits a oneshot from the OpenRaft core task; when the core
task dies, the receiver yields `RecvError` ("channel closed") and
the bridge recorded that as the failed-stop reason — masking the
real fatal error forever.

The core died on a transient snapshot-build `ENOENT`:

1. Lazy/background index builders publish sidecars by
   tmp+rename **outside the snapshot locks**:
   `write_sidecar` writes `<index>.sidx.tmp` then renames it to
   `<index>.sidx` (`src/sql/indexes.rs`). Same pattern:
   `<col>.gidx.tmp` (`src/attributes.rs`), `<col>.parted.tmp`.
2. `create_snapshot` phase 1 walks the tree under lock, lists the
   staging file, then capture-reads it — but the writer renames it
   in between.
3. `ENOENT` → `StorageError` returned by `build_snapshot` →
   OpenRaft treats a snapshot-build storage error as fatal →
   core death → permanent failed-stop.

Reproduced deterministically-ish by lowering the server-only
snapshot policy (`LogsSinceLast(5000)` → `(50)`) to amplify
snapshot builds: 2/2 amplified unfixed runs died with
`captured read 1970.01.01/t1/ix_7_401.sidx.tmp: No such file or
directory (os error 2)` → `when Write Snapshot(None): ...` fatal.

## Fix (`fix/raft-fatal`)

Three layers in `src/repl/snapshot.rs` / `src/repl/raft.rs`:

- **A. Plan-time exclusion.** Known sidecar staging suffixes
  (`.sidx.tmp`, `.gidx.tmp`, `.parted.tmp`, alongside the existing
  `.bm.tmp`/`.bin.tmp`/`.deleted.tmp`/`.updated.tmp`) are skipped
  when building the snapshot plan — unpublished staging bytes are
  never snapshot content. A trunc-capped *live* file is never
  skipped (dotted column names such as `a.tmp` are valid), so the
  skip is guarded by the trunc-limit map. No blanket `*.tmp` skip.
- **B. Capture-read tolerance.** A phase-1 captured read that hits
  `NotFound` on a `*.tmp` path (non-pointer, non-capped class)
  skips the file with a warning instead of failing the snapshot.
  Pointer/payload files stay strict: losing one would corrupt the
  captured tree.
- **C. Build retry.** `build_snapshot` retries the whole build up
  to 3 attempts on io `NotFound` (fresh snapshot dir per attempt,
  failed dirs cleaned up). Any residual vanish race outside A/B
  classes becomes a rebuild, not a fatal.

Plus observability (already in this branch):

- The bridge/watcher record the **real** core fatal (polled from
  `running_state`, first-error-wins) instead of "channel closed";
  distinct log lines for apply failure, log-append failure and
  snapshot-build failure name the failing site (path-context errors
  from `snap_io_ctx`, io kind preserved).

## Why not step-down?

Step-down on snapshot-build failure was considered and rejected:
the failure class here is a benign filesystem race, and layers
A–C remove it at the source. For genuinely persistent storage
errors, permanent failed-stop remains the fail-safe: a node that
cannot build snapshots cannot safely serve as leader, and silent
step-down/re-election loops would hide real corruption. The
operator-visible difference is that the node log and the client
error now name the first real cause.

## Proof

- Regression test `snapshot_excludes_transient_sidecar_staging_files`
  (`tests/snapshot_two_phase.rs`): staging files present in a live
  partition dir are excluded from the manifest; snapshot installs
  exactly.
- Amplified probe (policy 50): unfixed 2/2 failed-stop with the
  ENOENT above; fixed runs show no failed-stop (see task report for
  the plain caveats, including one fixed run degraded by not-leader
  spin-retry under heavy shared load).
- Vanilla-policy 600 s probes: no fatal before or after the fix
  (the race needs a snapshot build to land in the rename window).
