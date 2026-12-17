# txdml3 merge fix: manual-repl `TxDmlCommit` deadlock + orphan `.checksums` sweep

Branch `fix/txdml3` (merge commit `debe7e0` of main into `review/txdml3`).
Date: 2026-12-17. No commit made by the worker (leader commits).

## Root cause (STEP 1, reproduced and traced)

The pre-fix `high4_backup_inside_explicit_tx_refused` test hung at its
third `COMMIT` (WAL seq 4), not at the BACKUP refusal (25001 worked):

```
commit thread (Manual TxDmlCommit):
  delete_guard(t) -> pipeline barrier -> commit_guard(t) [HELD]
  -> repl_write_lock -> log_and_apply_locked
  -> apply_log_record_inner_impl -> bg_seal::wait_all_settled(root)   [waits]

bg-seal worker thread:
  publish() -> commit_guard(t) [WANTED] -> DoneSignal set only after publish
```

Merge-specific: main added the root-wide settle barrier in apply and
made seal publishes take the table `commit_guard`; the txdml commit
held that guard across the inline apply. Neither side alone deadlocks
(Raft arm drops commit guards after submit; standalone applies
directly bypassing `apply_log_record_inner_impl`). parking_lot guards
are reentrant per-thread, so the cycle is cross-thread through the
settle wait. Trace evidence on the pre-fix tree: `bg_seal publish:
taking commit_guard...` never followed by `commit_guard held`, while
the commit thread sat in `wait_all_settled`. Guard-order rationale
followed: `docs/design/RAFT-COMMIT-GUARDS.md` (never hold a commit
guard across a wait that needs a publish — cf. `execute_seal`).

## Fix

Settle-before-commit + drop-commit-before-apply, mirroring the Raft
arm and `execute_seal`:

- `src/sql/explicit_tx.rs` — Manual and Raft arms of
  `commit_disk_tx_dml`: delete guards -> barrier (-> repl write lock
  in Manual) -> **targeted settle of the touched (table, date)
  partitions** (`bg_seal` + `bg_vacuum` `wait_partitions_settled`) ->
  commit guards -> `build_tx_dml_commit` -> **drop commit guards** ->
  log/apply. Delete guards + repl lock stay held across apply, so no
  writer can interleave a layout change.
- `src/sql/exec.rs` — same pattern in COPY `commit_manual` and
  `commit_txs_group_manual` (settle tracks partitions before the
  commit guard; `commit_parts` computed under the guard; guard
  dropped before `log_and_apply_batch_locked`), and
  `manual_abort_tx` (commit guard taken for global order, dropped
  before `log_and_apply(TxAbort)`; apply re-takes it itself).
- `src/repl/apply.rs` — `TxDmlCommit` (and batches of only
  `TxDmlCommit`/`SeqAlloc`/`Noop`) classified via new
  `collect_txdml_targets` as targeted-settle records:
  `wait_partitions_settled` for the touched partitions instead of
  root-wide `wait_all_settled`. `TxCommit` and everything else keep
  `wait_all` (their commit paths now drop the guard first).
- `src/bg_vacuum.rs` — new `wait_partitions_settled` mirroring
  `bg_seal.rs:785`.

STEP 2 audit result: BACKUP (refused in-block; the hang was the
following COMMIT), SEAL/COMPRESS/VACUUM/ALTER/CREATE INDEX/DROP INDEX
/TRUNCATE/COPY/`esuyo_wait_for_seq` on a manual-repl leader all run
through the same commit/apply paths fixed above; standalone applies
directly and never had the cycle (kept as regression coverage). There
is no `CHECKPOINT` statement in the SQL parser (gateway classify
lists the keyword only) — the matrix runs it and accepts the error;
nothing hangs.

## STEP 4: orphan `.checksums-<pid>-<n>.tmp` sweep

- `src/partition.rs`: `is_checksums_staging_name` +
  `sweep_orphan_checksums_temps(root)` (recursive, depth-bounded).
  A temp is deleted only if its writer pid is dead and not ours
  (unix `kill(pid, 0)`; EPERM = alive) **or** its mtime is older than
  1 h. Legacy `.checksums.tmp`: age rule only. Fixed the inaccurate
  "swept by the next writer" comment.
- `src/sql/mod.rs`: sweep at disk-engine open, after
  `Database::open` took the root lock, only when not read-only.
- `src/ops.rs`: offline backup filters staging names out of the
  copied tree (same predicate as the Raft snapshot walk), so orphans
  are never shipped even before the next open sweeps them.

## Tests

New regression tests (all spawn the scenario and fail at a 60 s
deadline instead of hanging):

- `tests/backup_online.rs`:
  `txdml3_commit_with_pending_seal_manual_leader_all_kinds` —
  BEGIN/staged-INSERT/KIND/COMMIT for `commit-only`, BACKUP, SEAL,
  COMPRESS, VACUUM, ALTER, CREATE INDEX, DROP INDEX, TRUNCATE, COPY,
  CHECKPOINT, `esuyo_wait_for_seq`, with a bg-seal publish parked at
  fault point 3 on a manual-repl leader; marker-row visibility
  asserted after commit.
  `txdml3_commit_with_pending_seal_standalone` — same shape
  (commit-only/BACKUP/TRUNCATE) on a standalone engine.
- `tests/backup_offline.rs`:
  `orphan_checksums_temps_skipped_by_offline_backup_and_swept_at_open`
  — 1000 planted dead-pid orphans: offline backup ships none
  (tree + manifest checked), next open sweeps them, fresh own-pid
  and legacy temps survive.

Results (server `miguel@192.168.5.40`, `~/bench/wt-fix-txdml3-srv`,
flock + timeout, jobs=6):

- Pre-fix repro: `high4_...` hung >120 s. Post-fix: ok in 0.12 s.
- STEP 3 targeted suites ×3, all green every round:
  `backup_online` 29, `backup_offline` 11, `transactions_pg` 33,
  `transactions_repl` 6, `delete_equivalence` 18,
  `snapshot_two_phase` 13.
- txdml proofs (debug `esuyo-server`): kill-9 50 cycles passed
  (34 s); Raft 3-node proof 10 rounds passed (72 s); concurrency
  proof 600 s / 16 workers passed — 28,692 txs, watchdog untripped,
  model rows == db rows (13,382), 0 mismatches.
- Gates: `cargo fmt --check` clean;
  `cargo clippy --all-features --all-targets -- -D warnings` clean.
- Full suite (`cargo test --all-features --no-fail-fast`, server
  suite slot): **two consecutive runs, both rc=0** — 2737 passed /
  0 failed / 27 ignored each (233 test-result lines), 08:56-09:15
  and 09:16-09:34 UTC.

## NOT done / risks

- INSERT/COPY speed vs main (STEP 3 perf proof, 3 alternations on
  the laptop under `~/bench/run/quiet`) was **not run** within the
  time budget. The commit-path changes add one targeted settle wait
  per replicated commit (only partitions with in-flight bg work
  actually wait); no INSERT/COPY hot-path code changed.
- Raft-leader variant of the new tests: covered indirectly by the
  Raft txdml proof (10 rounds) and `transactions_repl`; the Raft arm
  got the same settle-before-commit change by inspection.
- STEP 4 age rule (>1 h) is not directly exercised (no portable
  mtime-setting in the test harness); the dead-pid and
  fresh-survivor paths are pinned. Non-unix platforms probe no pid
  liveness (age rule only).
- `CHECKPOINT` has no SQL statement to deadlock (see above).

## Cleanup commands (server)

```
find ~/bench/wt-fix-txdml3-srv/target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete
rm -rf ~/bench/wt-fix-txdml3-srv/proof-runs ~/bench/wt-fix-txdml3-srv/target
```

Full-suite results: run 1 (08:56:27-09:15:45 UTC) and run 2
(09:16:12-09:34:51 UTC), both `cargo rc=0`, 2737 passed / 0 failed /
27 ignored. Logs kept at `~/bench/run-txdml3/full1.log` and
`full2.log` on the server (deleted with the cleanup below if the
leader prefers; they are small).
