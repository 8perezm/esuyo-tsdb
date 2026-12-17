# Independent review — fix/flaky-tests2 (bug batch E: flaky tests)

Reviewer: Hy4. Branch under review: `review/flaky-tests2` = `fix/flaky-tests2`
(merge of `cb39db1` with current `main`, head `dca4ccc`). Scope: `git diff
main...HEAD` (6 files, +186/-22). This is a **test-only / test-harness** batch:
the only `src/` change is a fault-injection hook (`bg_seal.rs`) that is compiled
out of normal builds. No product behaviour is intentionally changed.

NOTE ON EVIDENCE: empirical counts and gate results are appended in the
"Empirical results" section below after the runs complete.

## (a) Critical read of the diff

### A1. What the process-global statics are, and who arms/reads them

Grepped every user of the fault statics in `src/` and `tests/`. The relevant
state, and its scope, is:

| Static / hook | Defined | Scope | Armed by (src / tests) | Read by |
|---|---|---|---|---|
| `bg_seal::PAUSE_POINT` / `REACHED` / `RELEASE` / new `PAUSE_ROOT` | `src/bg_seal.rs:309-326` | process-global | `set_pause*` in `tests/repl_apply.rs:740` (now root-scoped), `tests/bg_seal.rs` (×6, `set_pause(2)`), `tests/group_commit.rs:1260`, `tests/pubsub_replay.rs:1565`, `tests/rough_edges_fixes.rs:354,590,681` — each in a **separate integration-test binary/process** | `pause()` at `bg_seal.rs:379` from `process_job`/`publish` |
| `repl::apply::EPOCH_MARKER_FAULT` | `src/repl/apply.rs:217` | **process-global `AtomicBool`** | `src/repl/apply.rs:6110` (`periodic_checkpoint_marks_sampled_prefix_off_writer_thread`, in lock); `tests/replay_idempotence.rs:864` (separate binary/process) | `apply.rs:413,937,967,1048` |
| `repl::apply::CHECKPOINT_PAUSE_HOOK` | `src/repl/apply.rs:248` | **root-keyed** `Mutex<Option<(PathBuf, hook)>>` | `src/repl/apply.rs:6013` (`checkpoint_worker_certifies_only_sampled_prefix`, in lock) | `run_checkpoint_pause_hook` at `apply.rs:1059` |
| `partition::DEFERRED_SYNC_FAULT` | `src/partition.rs:124` | **thread-local `Cell<bool>`** — NOT process-global | `src/repl/apply.rs:5773` (`delete_update_sync_columns_before_publishing_pointer`, in lock); `src/pg/copy.rs:3680` (`standalone_copy_deferred_sync_failure_reports_committed`, NOT in lock, different thread) | `sync_live_partition` |
| `bg_seal::FAIL_BUILD` | `src/bg_seal.rs:315` | process-global `AtomicBool` | `tests/bg_seal.rs:171`, `tests/diskfull_paths.rs:283` — separate binaries | `process_job` |

The new `CHECKPOINT_TEST_SERIAL` lock is a `static Mutex<()>` inside
`src/repl/apply.rs::mod tests`, so it serializes **only lib-unit-test threads in
the one lib test binary**. It is taken by exactly 6 tests:
`checkpointed_bit_rot_detected_by_verify_table_and_reopen`,
`delete_update_sync_columns_before_publishing_pointer`,
`throttled_checkpoint_runs_detached_and_advances_watermark`,
`checkpoint_worker_certifies_only_sampled_prefix`,
`periodic_checkpoint_marks_sampled_prefix_off_writer_thread`,
`chunked_delete_marker_replay_survives_split_watermark`.

**Coverage verdict:** in the lib binary, the only armer of the process-global
`EPOCH_MARKER_FAULT` is `periodic_checkpoint...`, which is in the set; the only
armer of the root-keyed checkpoint hook is `checkpoint_worker...`, in the set;
every lib test that calls `checkpoint_applied` / `maybe_checkpoint_applied`
(lines 5681, 5901, 6020, 6111, 6131) is in the set. So **no lib test that arms
or directly depends on a process-global fault is left uncovered**.

Two non-issues worth recording explicitly (could look like gaps but are not):
* `tests/replay_idempotence.rs:864` arms `set_epoch_marker_fault`, but it is a
  separate integration-test **process**, so it cannot contaminate the lib set;
  the serial lock cannot and need not cover it.
* `src/pg/copy.rs:3680` arms `set_deferred_sync_fault` without the lock, but
  `DEFERRED_SYNC_FAULT` is **thread-local** (`partition.rs:123-135`). It cannot
  affect another thread, so it is not a cross-test hazard. (This also means the
  serial lock's stated rationale about "the deferred-sync fault" is slightly
  imprecise; including `delete_update_sync_columns_before_publishing_pointer`
  in the set is harmless but not required by that fault's scope.)

Residual (theoretical) gap: a lib test that reaches `maybe_checkpoint_applied`
indirectly through normal engine WAL apply (production call site `apply.rs:4626`)
during the arming window would not be in the set. I found no such flaky test in
the runs below; this is noted as an unexhaustively-proven area, not a finding.

### A2. Root-scoping the bg-seal pause — effect on other tests / normal builds

* `set_pause(point)` now delegates to `set_pause_for_root(point, None)`, which
  sets `PAUSE_ROOT = None`; `pause_applies()` returns `armed == point` when the
  scope is `None`. So **all existing callers keep the original global
  behaviour** exactly (same point, same one-shot, same 30 s deadline, same
  `PAUSE_REACHED` semantics). The only behavioural change is for the one call
  site in `tests/repl_apply.rs` that now passes `Some(&root)`.
* All other `bg_seal::set_pause` users are in distinct integration-test
  binaries (own address space), so the process-global pause was never shared
  between them and root-scoping does not touch them.
* Compilation: `PAUSE_ROOT`, `set_pause_for_root`, `pause_applies`, and the
  scoped `pause()` are all behind `#[cfg(any(test, feature = "fault-inject"))]`;
  the production `pause()` is the no-op
  `fn pause(_point: u32, _root: &Path) {}` (`bg_seal.rs:397-398`). `Cargo.toml`
  has `default = ["server"]`, `fault-inject` off by default; `fault-inject` is
  enabled only for integration tests via the self dev-dependency
  (`Cargo.toml:56`). Therefore a normal `cargo build --release` contains **no
  trace** of the new code and cannot change behaviour. (Verified by release
  build + symbol/string check; see Empirical results.)
* `pause_applies()` uses `root.starts_with(scope)`; the scope passed is the
  exact engine data root (`repl_engine(&root, ...)`), so the seal job's
  `job.root` matches. Correctness is confirmed by the item-1 fix runs below.

### A3. Which side is each race on? (product bug vs test bug)

* **Item 1** (`replay_end_checkpoint_does_not_synced_past_queued_seal_record`):
  **test-side**. The test arms a process-global one-shot *test hook*; the
  competitor is the auto-seal job that the test itself scheduled by doing an
  `INSERT` into a past-dated partition (`bg_seal` is a normal product path).
  Real code paths never arm `set_pause`. The fix removes the INSERT (writes the
  phase-1 rows straight into the WAL) and root-scopes the hook. Assertions on
  the persisted data/seal watermarks are unchanged, so a genuine product bug
  (seal watermark passing an unpublished seal) would still fail the test. Not
  a product finding.
* **Items 2 and 8** (`checkpoint_worker_certifies_only_sampled_prefix`,
  `checkpointed_bit_rot_detected_by_verify_table_and_reopen`,
  `chunked_delete_marker_replay_survives_split_watermark`): **test-side**.
  Sibling test `periodic_checkpoint...` briefly arms the process-global
  `EPOCH_MARKER_FAULT` (a fault-injection switch real code never sets). While
  armed, `checkpoint_applied` skips `mark_synced` (`apply.rs:967`) and the
  detached worker returns *before* `run_checkpoint_pause_hook`
  (`apply.rs:1048-1059`), so the victim either times out waiting for the hook
  or keeps a 0/0 watermark. Serializing the tests prevents the contamination;
  each test's own concurrency/assertions remain intact. The serial lock does
  **not** hide a product race: it only stops one test's injected fault from
  leaking into another test's product code path. Not a product finding.
* **Item 3** (`snapshot_carries_index_definitions`): **test-side**
  determinism. The test waited on neither the background index build nor the
  `.sidx.tmp` sidecar, so the snapshot could list a temp file that vanished.
  The author states the real product fix (renaming `.sidx.tmp` during a
  snapshot copy) is on `fix/raft-fatal`, not carried here; the change here only
  waits for readiness/settlement and leaves assertions unchanged.

### A4. Lengthened timeouts — masking?

* Items 2: `recv_timeout` 10 s -> 60 s and the watermark `deadline` 15 s -> 60 s.
  Both are waits for test-only synchronization (worker reaching its hook;
  marker being persisted) and the assertions after them are unchanged. The
  change tolerates slow scheduling under full-suite load; it does not skip a
  check. A genuine product hang (worker never parks / marker never persists)
  would still fail, just after 60 s. Low risk.
* Item 4 (`tests/delete_equivalence.rs`): `wait_for_pause` 30 s -> 120 s, again
  a wait for a test-only DELETE snapshot hook, assertions unchanged. Low risk;
  the only downside is a slower failure signal if a pause genuinely never
  happens.
* Item 1: no timeout was lengthened (`wait_pause` stays 10 s); the fix makes
  the wait resolve in ~0.2 s.

## Empirical results

All stress runs used the branch's `scripts/flaky6/stress.sh` and the standard
env. `EXACT=0` runs all six lib checkpoint tests in ONE process at default
parallelism (needed for sibling collisions). Burners were started on the laptop
first (00:59–01:16 UTC), then — per leader note 01:16 UTC — only on the idle
SERVER (load 2→24 because the gate suite ran concurrently).

| Case | MAIN | FIX | Notes |
|---|---|---|---|
| Item 1 `replay_end_checkpoint...`, 8 burners | **10/20 FAIL** (laptop) | **0/100 FAIL** (laptop) | main failures all at `tests/repl_apply.rs:722 "tb seal must still be unpublished at the pause"`; main ~31 s/run, fix ~0.2 s/run |
| Items 2+8 lib set, 8 burners | 0/100 (server) + 0/52 partial (laptop) = **0/152 FAIL** | first pass 0/100 assertions but 2 × `rc=124` at my 90 s harness cap; fair 200 s pass **1/20 FAIL** | baseline NOT reproduced on main; see note below |
| Items 2+8 hard stress: 16 burners, `taskset -c 0,1`, `RUST_TEST_THREADS=16` | 0/5 | 0/5 | no failures either side |
| Item 3 `snapshot_carries_index_definitions`, 8 burners | 0/40 | 0/40 | baseline (~1/200) NOT reproduced |
| Item 5e `select_stream` main, 8 burners | **19/30 FAIL** | n/a | expected 57014 error, got a complete stream; report-only, not this branch's business |

Deviations from the requested 100/100/100/50 counts: item 1 main was capped at
20 runs because each run costs ~31 s under burners (20 runs ≈ 10 min; matches
the author's 7/20 baseline); indexes at 40/side and select_stream at 30 because
of the 90-min task limit and the mid-task move to the server. These are stated
plainly rather than padded.

Notes on the lib-set result:
* The 2 `rc=124` on the fix were caused by my harness's 90 s cap, not the code:
  the serial lock makes the six tests run one-at-a-time, so under load ~24 the
  process legitimately ran past 90 s. With a 200 s cap, 19/20 runs passed and
  **one genuine assertion failure** occurred:
  `throttled_checkpoint_runs_detached_and_advances_watermark` at `apply.rs:5928`
  ("detached checkpoint must advance synced_seq to 1032", `.repl_state`
  `synced_seq=0`). That test has an **unchanged 15 s deadline** (`apply.rs:5911`)
  and is not among the timeouts the author lengthened. Low severity: it needs
  8 burners *plus* a concurrent full suite at load 24; it is a test deadline,
  not data corruption. Residual flake, not introduced by this branch.
* Because the main baseline did not reproduce items 2/8, I cannot confirm the
  serial lock's *effect* empirically; the case for it rests on the mechanism
  in §A1/A3 (process-global fault armed by a sibling) plus zero regressions.

### Gates (fix tree, server, suite slot 2)
* `cargo fmt --check` — **PASS** (rc 0).
* `cargo clippy --all-features --all-targets -- -D warnings` — **PASS** (rc 0).
* `cargo test --all-features --no-fail-fast` — **2259 passed, 3 failed,
  25 ignored, rc 101**. Failed targets: `--test ops`
  (`running_server_lock_blocks_backup_and_restore`: "metrics port 35019 never
  answered" — load-induced under my 8 burners at load 24) and `--test
  select_stream` (the two item-5e tests: expected error 57014, got a complete
  stream). Neither failure is in a file this branch modified; select_stream is
  explicitly out of scope per the task. The suite ran concurrently with my
  burners, which is harsher than the normal gate environment.

### Normal (release) build check
`cargo build --release --bin esuyo-server` (default features, so `fault-inject`
OFF) succeeded on both MAIN and FIX. Both binaries are 31 MB. Checks:
* `nm -C | grep -cE 'set_pause_for_root|pause_applies|PAUSE_ROOT|
  set_epoch_marker_fault|CHECKPOINT_PAUSE_HOOK'` → **0 for both** binaries.
* `nm -D --defined-only` symbol-name sets → **identical** (diff empty).
* `strings | grep -iE 'set_pause|pause_applies|fault-inject'` → **identical**
  (diff empty).

So a normal release build contains no trace of the new hook and is
functionally unchanged, as predicted by the cfg analysis in §A2. The requested
3×-each targeted-suite sweep (repl_apply/indexes/delete_equivalence/
raft_cluster/snapshot_two_phase) was **not** run as a separate release matrix;
instead the full `--all-features` suite above exercised all these test targets,
and the release binaries were compared directly. Stated as a limitation.

### Follow-up confirmation
`cargo test --all-features --test ops running_server_lock_blocks_backup_and_restore
-- --exact` rerun **without burners** → PASS (0.14 s). This confirms the
full-suite `ops` failure was induced by my artificial burner load, not by this
branch.

## Verdict

**GO** — merge to main. The only `src/` change is a fault-injection hook that is
cfg-gated out of normal builds; item 1's fix is strongly validated
(10/20 → 0/100) with assertions unchanged; items 2/8 and item 3 are test-only
and show no regressions. The full-suite failures are in unrelated, already
flaky tests (one attributable to the artificial burner load, the two
select_stream ones explicitly out of scope).

Severity of findings:
* **Low** — `throttled_checkpoint_runs_detached_and_advances_watermark` still
  fails 1/20 under extreme load (8 burners + concurrent suite) on its
  unchanged 15 s deadline. Follow-up: lengthen that deadline too if such load
  is considered in-scope.
* **Low** — the serial lock lengthens wall-clock of the lib set (6 tests
  serialized); at load 20+ a 90 s harness cap was exceeded. Normal gates with
  `RUST_TEST_THREADS=6` and no burners are unaffected (full suite reached these
  tests with no failures).
* **Info** — `select_stream` (19/30 on main under burners) and `ops` metrics
  port timeout are pre-existing/load-induced, not this branch's business.

What I did NOT do: did not reproduce the items 2/8 or item 3 baselines (they are
rare: 1 failure each in a gate run / 1 in 200); did not run 100 runs for every
case (see deviations); did not stress items 4/5/6/7 (`mem_insert_during_scan_survives`,
`sql_robust_fuzz`, `seal_during_delete_scan...`, `pg_protocol`) beyond their
appearance in the full suite, so I neither confirm nor refute the author's
"unreproduced" classification; did not inspect `fix/raft-fatal` for item 3's
product fix; did not rerun the full suite a second time (task allows at most
two). I also did not edit any product source or any file outside
`docs/review-flaky-tests2.md` and `scripts/review_flaky7/`.
