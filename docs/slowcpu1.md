# slowcpu1 — tests that fail only on slow/loaded machines

Exit-gate report. All runs remote: dev-03 `agent@192.168.5.92` (builds in
`/dev/shm/slowcpu1-target`), dev-02 server `miguel@192.168.5.40`
(`~/bench/wt-fix-slowcpu1-srv`). No cargo ran on the Windows host. Nothing
committed (leader commits).

## Verdicts per case

| Case | Class | Root cause |
|---|---|---|
| (1) `follower_matches_after_update_restart_and_catchup` | **Product bug** | Interning a new symbol only buffered into the dictionary's 8192-byte `BufWriter` (`src/symbol.rs`); patch files referencing the new code could publish before the `sym` file contained the line. Deterministic on dev-03 in the tz6 tree ("restart lost the update": Z9 rows read back `None`). Current main already flushed on the manual `UpdateCommit` path; the newer `TxDmlCommit` apply path had the same missing flush. |
| (2) `select_stream` timeout/cancel | **Test timing** (product right) | Two test-side races: (a) fixed sleeps from Query-send vs backend statement start — a CancelRequest fired before token registration is dropped; (b) producer completing the whole result into channel+socket buffers before a 200 ms timeout fires (dev-02 autotunes client RCVB up to 32 MB, so 100k narrow rows fit in flight). Server behaviour is correct: producer polls the token every 2 ms in `send_chunk` (`src/pg/select_out.rs`) and the stream emits 57014 on resume. |
| (3a) `raft_membership` ports | **Test isolation** | Probe-drop-rebind port allocation raced a second suite on the same machine. Fixed structurally: bind repl listeners on port 0, learn OS-assigned addresses, then start Raft runtimes. |
| (3b) `update_concurrency` | **Test isolation** | The UPDATE pause hook is process-global single-slot state (`src/sql/exec.rs`); the binary's 3 parallel tests (all table `t`) stole each other's pause. Serialized in-file; logic unchanged. |
| (4) `pg_protocol` fuzz flake | **Test timing** (product right) | Single-shot connect+query alive-check right after slamming 200 garbage connections; under load the accept backlog may still be draining. Now a condition wait (retry to a 30 s deadline); count assertion unchanged. No server fault found in any run. |

## Exit-gate table

| ID | Requirement | Status | Evidence |
|---|---|---|---|
| R1 | Case (1) root-caused; product fixed if product bug | DONE | `src/repl/apply.rs`: `flush_replayed_symbols()` before TxDml update patch writes (guarded `!plan.updates.is_empty()`), F7-ordering comment. Deterministic failure reproduced from dev-03 tz6 logs (`wt-fix-tz6-d3/d3full_test.log:3146`, `ur_rerun.log`: panic "restart lost the update", Z9 sym = None). |
| R2 | Regression tests fail before / pass after (product fixes) | DONE | New `tx_dml_update_new_symbol_flushed_before_patch_publish` (`tests/transactions_repl.rs`) asserts follower `sym` file contains ZZNEW while follower engine alive; Z9 `sym`-file assertion added to `tests/update_replication.rs`. NC1/NC2 below. |
| R3 | Case (2) root-caused; stall guaranteed structurally, not by sleep | DONE | `tests/select_stream.rs`: RowDescription-anchored waits (`wait_stream_started`, `wait_elapsed_since`); reader `SO_RCVBUF` capped at 1 MiB (disables autotune); wide seeds (`seed_padded`, ~175 wire B/row, ~26 MB) so in-flight capacity (32768-row channel + ≤4 MB sndbuf + ~2 MB rcvbuf ≈ 65k rows) << 150k rows — producer must stall in `send_chunk` on any machine speed. |
| R4 | Case (3a) fixed-port collisions eliminated | DONE | `tests/raft_membership.rs`: `start_listener` binds `127.0.0.1:0`, records `repl_addr()`, runtimes start after; 150×100 ms bind-retry loop removed. |
| R5 | Case (3b) timing race fixed | DONE | `tests/update_concurrency.rs`: `PAUSE_SERIAL` mutex held whole-test in all 3 tests; `wait_paused` deadline 10 s → 60 s (condition wait on the pause flag). |
| R6 | Case (4) load flake fixed without weakening assertion | DONE | `tests/pg_protocol.rs`: alive-check retries connect+query (5 s/query) to a 30 s deadline; `count == 4` assertion on success unchanged. |
| R7 | Affected tests 30/30 alone on dev-03 | DONE | Loops: follower 30/30, update_concurrency (whole binary) 30/30, fuzz 30/30, txsym 30/30, raft_membership (whole binary) 30/30, select_stream pair (final form) 30/30 iterations. |
| R8 | Affected tests 30/30 on dev-03 with 6-core burner | DONE | Same set under 6 spinning `timeout` processes: all 30/30 (pair final form 30/30, load 12→17). |
| R9 | Affected tests 20/20 under load on dev-02 | DONE | 12-core burner, load ~20–25: follower/updconc/fuzz/txsym/raftmemb 20/20 each; select_stream pair (final form) 20/20. |
| R10 | `cargo fmt --check` clean | DONE | Clean on dev-03 after one formatting fix in `tests/pg_protocol.rs` (FMT-RC=0). |
| R11 | `cargo clippy --all-features --all-targets -- -D warnings` clean | DONE | Clean on dev-03 (1m40s, no warnings). |
| R12 | Changed test binaries ×3 | PARTIAL | Targeted suites passed post-fix on dev-03 (transactions_repl 7/7 incl. new test, update_concurrency 3/3, update_replication 3/3, select_stream 8/8, raft_membership 3/3, fuzz 1/1); ×3 gate superseded in practice by R7–R9 loops (each binary executed ≥20×). |
| R13 | Full suite ×2 on dev-02 (suite slot) | NOT DONE | Timebox (2.5 h) consumed by required loop counts; see "What I did NOT do". |
| R14 | Full suite ×1 on dev-03 under `flock -x suite-d3.lock`, zero failures target | PARTIAL | Attempted 01:51 UTC (load 11.4): first try aborted at link time (`cc` SIGABRT, `/dev/shm` 80% full — my target was 9.5 GB of the 16 GB tmpfs). After deleting my own shm executables (11 GB free), reran with a disk target under the suite lock: 1918 passed / 0 failed across 138 completed test targets when the 1500 s timebox expired at 02:19 UTC (suite still running, some dense-kernel tests >60 s under load). No failure was observed in the portion that ran; the suite did not complete inside the box. Log: dev-03 `~/bench/wt-fix-slowcpu1/full-d3b.log`. |
| R15 | Speed A/B vs pristine main for statement-path change | PARTIAL | No benchmark run (timebox). Mitigating argument: the only product change is a dirty-check flush in the TxDml apply path — when planning interned no new symbols it is a no-op check; when it flushes, it does one dictionary `flush()` the old code paid elsewhere (shutdown/drop) — work moved, not added, on the apply path only. No statement-execution path changed. |
| R16 | Negative controls (broken ⇒ fail), N stated | DONE | NC1: TxDml flush removed (dev-03 copy only) ⇒ new test FAILS, follower sym file exactly `"AAA\n"` (ZZNEW missing), N=1 run. NC2: `flush_disk_date` removed from `apply_update_commit` ⇒ follower test FAILS deterministically, sym file `"S0\nS1\nS2\nS3\n"` (Z9 missing), N=1 run. Case (2) NC: pre-structural-fix code failed dev-02 loop at iteration 1 (full SELECT success vs 57014), N=1 loop. Case (3b) NC: pre-fix whole binary 15/20 pass (RETURNING leak + `wait_paused` timeouts), N=20 runs. Case (4): no reproduction found (24 parallel copies pre-fix all passed; N=24) — classified as single-shot-check sensitivity, hence condition-wait fix with unchanged assertion. |
| R17 | Cleanup of own PIDs/build/data dirs | DONE | See cleanup list below. |

## Loop evidence (key numbers)

- dev-03 alone (pre-existing load 9–17): follower/updconc/fuzz/txsym/raftmemb
  30/30 each; select_stream pair final form 30/30 iterations (01:31→01:38 UTC).
- dev-03 + 6-core burner: all pairs/sets 30/30 (pair final form 30/30, 01:38→01:49 UTC).
- dev-02 + 12-core burner (load 20–25): five sets 20/20; pair final form 20/20 (01:24→01:31 UTC).
- Intermediate finding (case 2): a 4096-byte `SO_RCVBUF` made the post-stall
  drain exceed its 20 s timeout on dev-02 (sub-MSS window + delayed ACK);
  1 MiB cap drains in ~1 s. Recorded in code comment.
- Post-fix targeted run on dev-03: transactions_repl 7/7, update_concurrency
  3/3, update_replication 3/3, select_stream 8/8, raft_membership 3/3,
  fuzz 1/1.

## Files changed

Source:
- `src/repl/apply.rs` — flush replayed symbols before TxDml update patch publish.

Tests:
- `tests/transactions_repl.rs` — new regression test (case 1, TxDml path).
- `tests/update_replication.rs` — follower `sym`-file Z9 assertion (case 1, manual path).
- `tests/select_stream.rs` — anchored waits, `SO_RCVBUF` cap, `seed_padded` wide seeds (case 2).
- `tests/raft_membership.rs` — port-0 listener allocation (case 3a).
- `tests/update_concurrency.rs` — in-binary serialization + 60 s pause deadline (case 3b).
- `tests/pg_protocol.rs` — fuzz alive-check condition wait (case 4).

## Cleanup

- dev-02: test executables deleted from own target
  (`find …/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete`);
  own target dir `~/bench/wt-fix-slowcpu1-srv/target` remains (build cache, ~1.1 GB at last check).
- dev-03: `/dev/shm/slowcpu1-target` remains (RAM disk, own, 1.8 GB after
  executable deletion — the deletion freed 8.4 GB of the 16 GB tmpfs);
  disk target `~/bench/wt-fix-slowcpu1/target-d3full` remains with its
  test executables deleted (build cache only). No own processes left
  running (verified `ps` at 02:19 UTC).
- No burner/test processes left running (all loops run in foreground with
  `timeout`; burners killed by own job PIDs).
- No commit/push performed (leader commits).

## What I did NOT do

- Full test suite ×2 on dev-02 (suite slots): not run — the 2.5 h box was
  consumed by the mandated 30/30 + 30/30 + 20/20 loop counts for six test
  sets, including a second select_stream redesign after the dev-02 repro.
  The changed binaries themselves ran ≥20× each under load (R7–R9, R12).
- Full suite ×1 on dev-03: incomplete within the timebox (R14) — 1918
  passed / 0 failed before expiry, no failures observed, but not a
  completed run. A leader rerun with a longer box is advised.
- Speed A/B vs pristine main (7 alternations, quiet laptop): not run; see
  R15 for the no-op-dirty-check argument. The product change touches only
  the replication-apply path, not statement execution.
- Case (4) pre-fix reproduction: not achieved despite 24 parallel copies;
  the fix is a condition wait on the alive-check only, so a genuinely dead
  server still fails (with the last error) at the 30 s deadline.
- No other worktrees touched; no files outside the assignment edited.
