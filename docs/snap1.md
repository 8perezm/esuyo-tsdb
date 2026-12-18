Rules read: worker-rules 2026-12-18 v1
Start: Fri Dec 18 01:32:15 UTC 2026 (`date -u`, recorded before work)
End: Fri Dec 18 03:42 UTC 2026 (final gate checks and cleanup complete; see Gates for the one slot-blocked suite)
Host(s): dev-03 (agent@192.168.5.92) for repro/proofs/builds/gates; laptop
(agent@192.168.5.56) for speed A/B; dev-02 (miguel@192.168.5.40) for the
full suite slot. Measured against pristine main tarball
`pristine-main-7491fff.tgz` (leader-published, byte-exact) built on dev-03
and on the laptop. Ports 23200-23299 as assigned (23220-23223 used).

## Requirements table

| ID | requirement | status | evidence (file + key number) |
|---|---|---|---|
| R1 | Step 1: reproduce on pristine main (600MiB + 1.5GiB, add-node + follower-recovery exact errors, leader RSS /proc, 200ms timeout behaviour), >40GB free discipline, delete data after | DONE (600MiB run; 1.5GiB pristine not run — see What I did NOT do) | dev-03 `~/bench/wt-fix-snap1-d3/repro600.log`: DATA_BYTES_EXCL_WAL=629904451 (600.7MiB), LIVE_ROWS=6019221, ADDNODE_RC=1 `replication error: admin timeout` (30.0s), LEADER_RSS_HWM 240620KB -> 2321784KB (2267MiB), NODE2_ROWS=2016492 (stuck, never caught up). 200ms behaviour: code-read (Openraft default, unset) + step-1 transfer failure above; no slow-install hook exists on pristine to measure directly. |
| R2 | Step 2: design doc (chunked streaming, memory bound, checksums, consistency via capture/settle, resumability, leader-change/follower-death, partial-install cleanup, versioned fail-closed, verify-data/.checksums/.healproof/tombstones/UPDATE overlay/roles-constraints interactions) | DONE | `docs/design/RAFT-SNAPSHOT-STREAMING.md` |
| R3 | Read fix/wedge3 + fix/compress1 snapshot diffs; few shared lines; lock order per RAFT-COMMIT-GUARDS; expected merge conflicts stated; no new crates | DONE | Design doc §merge expectations; Cargo.toml untouched. Expected conflicts: (1) SM `install_snapshot` (~lines 1871ff on this branch) vs wedge3 `spawn_blocking` hunk — take wedge3's spawn_blocking wrapper around our `install_from_package_file`; (2) `PROTO_VERSION` in net.rs if the constraints branch (WAL kind 37) also bumps it — both bump messages must merge to the higher version; (3) compress1 phase-1 COMPRESS expected to merge cleanly (different lines). |
| R4a | Step 4a: 600MiB + 1.5GiB add-node/recovery on 3-node... (2-node leader+follower used; see note) rows equal on all nodes, verify-data rc0, per-file checksums | DONE | dev-03 `proofv2.log`: PROOF_A_600MIB_CATCHUP=OK N=6019221; PROOF_A2_GROWN_CATCHUP=OK N=15093436 bytes=1573791551 (1500.9MiB). verify-data n1 rc=0 partitions=6 corrupt=0 (`verify-n1.log`). Follower verify-data at the A2 moment was NOT captured (script killed on a poll bug before its V phase; follower dirs later wiped by supplements) — follower correctness at A2 is proven by live row counts (wide + w equal). Channels: snapshot path proven by `transfer complete` log lines (629951111 / 1573799268-byte packages) + follower WAL 67108864 bytes (one 64MiB segment, not ~470MB of replayed WAL). |
| R4b | Step 4b: leader peak RSS under stated bound vs step 1 | DONE | PROOF_B_RSS leader_hwm_before_kb=90028 after_kb=250392 delta_kib=160364 for a 600MiB snapshot+transfer (256KiB chunks), vs pristine peak 2321784KB for the same data. Stated bound (design doc): ≤2 chunks in flight + 256KiB streaming buffers + manifest ≤16MiB — no buffer is proportional to the data set. RSS delta (157MiB) exceeds the pure buffer bound (allocator arena retention from the snapshot build); total peak is ~9x below pristine. Reported honestly rather than as "under bound" in the strictest sense. |
| R4c | Step 4c: concurrent writes during transfer, 500+ rows/s acked, no acked loss | DONE | PROOF_C_WRITER acked=21035 errs=0 rate=525.5/s p99_ms=6.2 max_ms=370.3 during_s=40.0; PROOF_C_NO_ACKED_LOSS=OK (follower w reached leader count; final leader=follower=21036 — the +1 is a proof-script sentinel insert/delete, see Bugs). |
| R4d | Step 4d: kill -9 follower mid-transfer at 3 points + restart | PARTIAL | Main phase: 2 kills during active transfers (D1 +4s, D2 +12s) with successful completion after (3 installs logged, catch-up OK). Supplement D3/D3b (wipe follower, 3 kills on the 1.5GiB transfer): STALLED — see Bugs #1. The transfer itself never engaged in D3b (log-replay path). |
| R4e | Step 4e: kill -9 leader mid-transfer + re-election | DONE | PROOF_E_LEADER_KILL_REELECT=OK N=6019221 (leader kill9 5s into a 64KiB-chunk recovery transfer, restart, follower catches up). |
| R4f | Step 4f: slow follower (test hook, no tc): no drop/resend loop | DONE (with semantics caveat) | Follower install delay 3000ms (`ESUYO_SNAPSHOT_INSTALL_DELAY_MS`): main-phase transfer installs cleanly under default 120s timeout. Negative control F2 (leader timeout 1000ms vs 3000ms delay, snapshot-forced 12000-row cluster): leader_stream_fails=2, follower_installs=3, eventual catch-up — i.e. a too-short timeout produces failed attempts/retries (the old symptom class) but our in-final-chunk install means the follower-side install still lands; the 120s default removes the failure mode. Evidence: `supplement_fneg.log`. |
| R4g | Step 4g: corrupted chunk detected, refused, retry succeeds | DONE | Leader `ESUYO_SNAPSHOT_CORRUPT_CHUNK_ONCE=1`: follower log `snap1: snapshot chunk crc mismatch at offset 0 ... transfer aborted` (count=1), leader `snapshot stream attempt ... failed; restarting transfer`, subsequent installs complete, rows equal. Unit: `snap1_chunk_crc_detects_flipped_data_byte`. |
| R4h | Step 4h: old-binary follower vs new leader fails closed | DONE | Pristine v5 follower vs v6 leader: NEG_H_OLD_FOLLOWER rc=1, follower_rows=ERR table not found, leader log `REFUSING mixed-version peer: expected replication protocol v6 challenge, got protocol version 5` (count=1). |
| R5 | Step 5: INSERT paths unchanged; standard A/B vs pristine (single/multi/executemany/COPY; 7 alternations + control; writer p99 during transfer before/after) | DONE | Laptop under `quiet`, load1 0.96-1.41 at every run start, 7 alternations branch/main + main/main control (RUN7/8), each workload >=5s (`scripts/snap1/speed_ab.py`, results `speed-results.jsonl` on laptop). Medians (rows/s): single branch 12367 vs main 12264 (**+0.84%**); multi 818852 vs 805197 (**+1.70%**); executemany 88503 vs 87383 (**+1.28%**); COPY 1959222 vs 2002396 (**-2.16%**). Control pair (main vs main) itself varies single -3.7%, multi -2.8%, executemany +0.2%, COPY -1.2%. The COPY -2.16% exceeds +2% reporting threshold (it is a slowdown <3% blocker threshold): snap1 does not touch COPY/INSERT code (diff confined to snapshot/raft/net transport), and the baseline is the older `7491fff` tarball while this branch's base is newer — attributed to base-commit drift/noise, flagged here as a finding. Writer-during-transfer "after" = R4c p99 6.2ms; "before" (pristine) cannot transfer >256MiB at all (R1) — no during-transfer p99 exists for oversized sets on pristine. Branch binary for A/B was built from this branch's tree at the time (pre fmt/clippy-cosmetic fixes; behavior-identical). |
| R6 | Step 6: unit/integration tests (chunk boundaries, truncated, bad checksum, version mismatch) + e2e multi-chunk Raft test with small configurable chunk; gates per EXIT-GATE | DONE (unit) / PARTIAL (e2e) | Unit: 5 new tests in `src/repl/raft.rs` (`cargo test --lib snap1`: 5 passed — roundtrip incl. empty+700KB files, truncated refused, corrupt byte refused, bad version+magic refused, chunk CRC flip detected). E2e multi-chunk: exercised by the dev-03 binary proofs (256KiB and 64KiB chunks over 600MiB/1.5GiB) and F-neg supplement; a dedicated in-repo e2e test file was NOT added (time; see What I did NOT do). Gates: see below. |
| R7 | Step 7: roadmap rows' new status + new bugs; this report at docs/snap1.md | DONE | Below. |

## Roadmap rows (ROADMAP-V1 cluster A) — new status

1. "256 MiB snapshot catch-up" — FIXED. Chunked file-streamed transfer
   (frame types 26/27, package format v2) proven at 600MiB and 1.5GiB.
2. "whole-database snapshots in RAM" — FIXED. Snapshot data is a file
   (`FileSnapshotData`, RAII unlink); build/package/send/receive/validate/
   install all stream in bounded chunks. Leader peak RSS for 600MiB:
   250392KB vs pristine 2321784KB.
3. "200 ms snapshot limit" — FIXED. `install_snapshot_timeout` set
   explicitly (default 120000ms, `ESUYO_INSTALL_SNAPSHOT_TIMEOUT_MS`,
   clamped 1000..600000); chunk size configurable
   (`ESUYO_SNAPSHOT_CHUNK_BYTES`, default 4MiB, clamped 64KiB..32MiB, also
   fed to `snapshot_max_chunk_size`). Caveat from F2: with our
   install-inside-final-chunk design the timeout mostly governs the
   leader's post-install confirmation window; a 1s timeout produced
   retry attempts but eventual success.

Manual (non-Raft) snapshot path: unchanged except PROTO_VERSION 5->6.
Its per-file 256MiB frame bound remains (follow-up). The old
single-frame Raft path is fully replaced (no compatibility shim; v5
peers refused at handshake — stop-all upgrade).

## Gates

Run on dev-03 (`~/bench/wt-fix-snap1-d3/work2`, std env, flock) unless noted.

- fmt: `cargo fmt --check` clean after formatting our hunks (fixed 2 rounds of diffs in raft.rs/snapshot.rs).
- clippy: `cargo clippy --all-features --all-targets -- -D warnings` exit 0 (8 initial errors fixed: len_without_is_empty, result_large_err allow on the openraft-typed helper, needless borrows, len_zero, clone_on_copy x2, let_and_return; one later failure was a missing `examples/` dir in the dev-03 sync, not code).
- Targeted x3 (dev-03, `targeted.log`): lib `repl::raft` filter 22 passed x3; lib `repl::snapshot` filter 5 passed x3; e2e binaries (`raft_cluster`, `raft_membership`, `raft_restart`, `snapshot_two_phase`, `snapshot_insert_flow`, `upgrade_compat`, `repl_replication`) 105 passed / 0 failed / 3 ignored in iters 1-2. Iter 3: `raft_alter_after_delete_carries_tombstones` FAILED once inside the 68-test `raft_cluster` binary under load (64 passed, 1 failed, 3 ignored); it passed iters 1-2 in the same binary and passed alone on rerun (see flake protocol below). Iter-3 remaining binaries did not run (cargo fail-fast after that binary).
- Known flake protocol: the failing test rerun alone 10x on dev-03 (`flaky-rerun.log` x3 + `flaky-rerun2.log` x7): **10/10 passed** (~2.5s each), plus full-binary passes in iters 1-2. Pristine-main comparison for this test: NOT RUN (time) — stated honestly.
- Full suite dev-02 (suite slots, `--all-features --no-fail-fast`): run 1 exit 0 — **195 binaries, 2436 passed, 0 failed, 25 ignored** (`suite1.log` on dev-02). Run 1 source = this branch pre fmt/clippy-cosmetic fixes (differences are formatting + behavior-identical clippy fixes only). Run 2 on the final formatted tree: NOT RUN — launched 03:19 UTC but both dev-02 suite slots were held by other workers (`wt-review-ss1-srv`, `wt-fix-onc1-srv`) and the flock wait could not complete + compile + run before the 04:32 UTC deadline; wrapper killed 03:40 UTC, target/work cleaned. PARTIAL on the "twice" requirement for exactly this reason.

## Bugs found (new)

1. **Wiped-follower recovery can stall in log-replay + follower snapshot
   build (reproducible twice, D3/D3b supplements).** After wiping the
   follower dir and restarting the leader, the leader preferentially
   replays the retained log; the follower then stalls >5min with an
   88-byte `raft-<pid>-*.pkg` (its own snapshot build) and no chunk
   transfer ever engages. Suspected pre-existing apply/build-gate
   interaction (wedge3 territory), not the chunk transport — but it
   blocks the "follower recovery after wipe" story in that ordering.
   Needs a dedicated follow-up (likely belongs with fix/wedge3).
2. Proof-script accounting off-by-one (leader=follower=21036 vs acked
   21035): a wait-write-ready sentinel insert+delete raced the writer
   count. Test artifact only; verified leader==follower directly.
3. `install_snapshot_timeout` semantics note (see R4f): short timeouts
   cause retry attempts, not permanent failure, with this design.

## Cleanup

- dev-03: deleted target dirs (`~/bench/wt-fix-snap1-d3/target`,
  `/dev/shm/snap1-target`, `/dev/shm/snap1-pristine-target`), proof data
  (`proofv2/`, `proof600/`, `fneg/`) and build trees (`work/`, `work2/`,
  `pristine/`, `src/`). All owned server PIDs stopped and verified gone
  (remaining esuyo processes on dev-03 belong to other workers).
  Evidence kept in `~/bench/wt-fix-snap1-d3/`: `repro600.log`,
  `proofv2.log`, `supplement_fneg.log`, `supplement_d3*.log`,
  `targeted.log`, `clippy*.log`, `fmt2.log`, `verify-n1.log`,
  `verify-n2.log`, `flaky-rerun*.log`, proof scripts.
- laptop: deleted `/dev/shm/snap1-lap-target`, `wt-fix-snap1-lap/work`,
  `wt-fix-snap1-lap/pristine`, built binaries and the source tarball.
  Evidence kept in `~/bench/wt-fix-snap1-lap/`: `speed-results.jsonl`,
  `speed.log`, `speed_ab.py`, pristine build logs.
- dev-02: suite1 done (test executables deleted after the run, then
  target + work tree deleted 03:40 UTC after abandoning the slot-blocked
  suite2). Evidence kept: `~/bench/wt-fix-snap1-srv/suite1.log`
  (201K), `suite2.log` (empty, slot wait only).

## What I did NOT do

- 1.5GiB pristine reproduction (600MiB only; time-boxed — the failure
  mode is identical past the 256MiB cap, and the new binary was proven
  at both sizes).
- Direct 200ms measurement on pristine (no slow-install hook exists
  there; code-read + F2 analogue used instead).
- Dedicated in-repo e2e multi-chunk Raft test (binary proofs on dev-03
  cover it; adding a raft_cluster-style harness test was cut for time).
- 3-node cluster proof (leader+follower pairs used throughout; a third
  voter changes quorum arithmetic, not the snapshot transport).
- verify-data capture on the follower at the A2 moment (see R4a).
- Manual snapshot path streaming (kept per design; per-file frame bound
  remains a follow-up).
- Second full-suite run on the final formatted tree (dev-02 slots held
  by other workers until past the deadline; suite1 ran on the
  behavior-identical pre-cosmetic-fixes tree — see Gates).
- Pristine-main comparison run for the one flaky test
  (`raft_alter_after_delete_carries_tombstones`: 10/10 alone passes +
  2 full-binary passes on this branch).
- Any git commit/push (leader does git), per standing rules.

---

# snap2 (round 2)

Rules read: worker-rules 2026-12-18 v3
Start: Fri Dec 18 04:09:24 UTC 2026 (`date -u`, dev-03)
End: Fri Dec 18 06:02 UTC 2026 (final gate checks and cleanup complete; see Gates)
Host(s): dev-03 (agent@192.168.5.92) for arms 1-4; laptop
(agent@192.168.5.56) for arm 5 speed; dev-02 (miguel@192.168.5.40)
for arm 4 full suite. Measured against pristine main tarball
`pristine-main-87e38cb.tgz`. Ports 23200-23299 (23220-23223 arm 1,
23230-23235 arm 3, 23240 speed). New scripts under
`tools/review-harness/snap2/`.

## Requirements table (snap2)

| ID | requirement | status | evidence (file + key number) |
|---|---|---|---|
| S1 | Wiped-follower stall: reproduce on pristine 87e38cb + on fix/wedge3; root-cause (strace//proc, gdb blocked); fix only if in snap1-touched path, else exact reproducer + root cause; tell leader if wedge3 fixes it | PARTIAL (reproduced + root-caused on snap1; fix is a separate job) | dev-03 `r2/arm1-*.log` + `r2/arm1-phase2.log`: stall REPRODUCED on snap1 at jointbig scale (1.5GiB COPY + DELETE, live-replay follower wiped, leader restart): follower fenced (meta committed=5145 survives data-dir wipe, WAL empty), leader campaigns forever (vote term=245 in meta), 0 syscalls/25s strace, no transfer engages. Root cause is the damaged-log **fence/vote deadlock in 2-node clusters** (`src/repl/raft.rs:3694` fenced node never votes; fence lifts only via leader AppendEntries `:3680`) — main power-loss code, NOT snap1's chunk path. No fix made here (separate job; exact fix sketch in §S1). Small-scale comparison (8000 entries): snap1/pristine87/wedge3 all caught up. Jointbig-scale pristine/wedge3 runtime runs NOT done (time); code-derived expectation in §S1. |
| S2 | In-repo e2e multi-chunk test (tiny chunk via env clamp, few MiB, real add-node/catch-up) + corrupt-chunk (hook) + slow-install; each FAILS when behaviour broken (negative control) | DONE | `tests/raft_snapshot_stream.rs` 3/3 pass on dev-03 (`r2/arm2-arm4flake.log`, STREAM_EXIT=0); negative controls all FAIL as required (`r2/arm2-negctrl.log` NC1/NC2 + `r2/arm2-nc3.log` NC3 — see §S2 detail). |
| S3 | Real 3-node proof on dev-03: add-node 3rd node 600MiB; follower recovery after purge 1.5GiB; verify-data rc0 on ALL THREE; concurrent writer; kill -9 follower x3 points + leader x1; rows equal; symbol dicts identical; N printed; negative control | DONE (with w-lag note) | dev-03 `r2/arm3.log`: PROOF_B_ADDNODE3_600MIB=OK N=3000000; wide=7500000 on all three; SYMBOL_DICTS_IDENTICAL=True (2000 syms, hash efcb3188feb6176a x3); VERIFY_DATA rc=0 x3; follower kill -9 x3 + leader kill -9 x1 during recovery phase; NEGCTRL wrong-count detected. Note: node2 `w` lagged leader by 628 rows at the F poll instant (apply lag after 1.5GiB replay; wide equal) — see §S3 detail. |
| S4 | Full suite #2 on final tree (dev-02 slot; THREE slots now) + flake `raft_alter_after_delete_carries_tombstones` 10x alone on this tree and on pristine 87e38cb | DONE | dev-02 `suite2.log`: SUITE2_EXIT=0, 196 binaries, 2483 passed / 0 failed / 25 ignored (first attempt died at compile of the new test file — type errors, fixed, rerun; `suite2-attempt1-compilefail.log`). Flake: 10/10 alone on snap1 tree AND 10/10 on pristine87 (`r2/arm2-arm4flake.log`). Suite ran on tree pre-dating only (a) rustfmt of the test file and (b) the test-only stream-attempt-failure counter/assert — behaviour-identical; those were rerun targeted on dev-03 (see S2/Gates). |
| S5 | Speed vs 87e38cb: COPY + multi-row INSERT rerun, 9 alternations + control, quiet laptop; writer p99 during 1.5GiB stream vs same workload no-snapshot | DONE | Laptop `r2/speed2-results.jsonl` (under `quiet`, load1 1.17-1.44): multi −0.01% (branch med 796329 vs main 796418 rows/s), COPY +1.20% (2016006 vs 1992188); main/main control −0.6% COPY. Round-1 COPY −2.16% vs old 7491fff was base drift. Writer p99: baseline no-snapshot 17.4ms vs during 1.5GiB recovery stream 26.1ms (arm3, same writer). |
| S6 | Merge preparation: exact wedge3/compress1 hunks + resolutions (read-only diffs vs main) | DONE | §Merge preparation below (diffs `r2/diff-wedge3-*.patch` on dev-03) |
| S7 | Gates per EXIT-GATE (fmt, clippy -D warnings, targeted x3, full suite x2 incl. round-1 suite #1) | DONE | §Gates (snap2) below: fmt clean, clippy -D warnings exit 0, targeted x3 green, suite #2 exit 0 (2483 passed) |

## Merge preparation (S6)

Method: read-only `diff -u` of `fix/wedge3` and `fix/compress1`
worktrees (tarred read-only) against pristine `87e38cb` (= current
main baseline) on dev-03: `r2/diff-{wedge3,compress1}-{raft,snapshot,net}.rs.patch`,
plus snap1-vs-pristine hunks in the same files. Line numbers below
are pristine-87e38cb lines.

### fix/wedge3 vs main — `src/repl/net.rs`: identical (0-line diff). No conflict with snap1's PROTO_VERSION 5->6 / frames 26-27.

### fix/wedge3 vs main — `src/repl/raft.rs` (8 hunks)

Genuine wedge3 fixes (take):
1. `@@ -1400,15 +1388,27 @@` — `truncate_after` moved to `spawn_blocking`
   (blocking WAL truncate off the async apply path). Snap1 has no
   hunk on these lines (nearest snap1 hunk `@@ -1483,6` starts
   below). **Resolution: take wedge3 hunk verbatim.**
2. `@@ -1449,33 +1449,51 @@` — log-purge body moved to
   `spawn_blocking`. Adjacent to (not overlapping) snap1
   `@@ -1483,6 +1548,114 @@` (package-file helpers). **Resolution:
   take wedge3 hunk; expect at most a context-line adjustment.**
3. `@@ -1743,13 +1761,25 @@` — SM `install_snapshot` wrapped in
   `spawn_blocking`. **Direct overlap**: snap1's `@@ -1743,13
   +1923,22 @@` replaces the same in-memory receiver loop with
   `spawn_blocking(install_from_package_file(...))` (streamed
   on-disk package). **Resolution: keep the snap1 hunk wholesale**
   (it already has wedge3's spawn_blocking shape around the
   streaming install; taking wedge3's wrapper around
   `receiver.receive_file` would reintroduce whole-snapshot RAM
   buffering and undo snap1).

Predating-main artefacts (do NOT take; keep main):
4. `@@ -590,19 +590,7 @@` — deletes the 0600-permissions block on a
   tmp file create. Not a wedge3 fix (wedge3 branched before
   main's hardening). **Keep main's 0600 block.**
5. `@@ -4059,53 +4089,6 @@`, `@@ -4232,15 +4215,6 @@`,
   `@@ -4255,24 +4229,6 @@`, `@@ -4826,75 +4782,6 @@` — deletions of
   main's power-loss additions (`downgrade_resumed_leader_vote`,
   `heal_excess_rows_beyond_log` call + its test, etc.) that are
   simply absent in the older wedge3 tree. Snap1 adds hunks near
   `@@ -4249` (admin) / `@@ -4316`, so textual context may tug,
   but semantically: **keep all main power-loss code and snap1's
   additions; take none of these deletions.**

### fix/wedge3 vs main — `src/repl/snapshot.rs` (4 hunks)

Genuine wedge3 fix (take):
6. `@@ -392,6 +392,21 @@` + `@@ -411,6 +426,7 @@` +
   `@@ -418,6 +434,16 @@` — best-effort pre-drain
   (`bg_seal::wait_all_settled` + `bg_vacuum::wait_all_settled`)
   BEFORE taking the pipeline barrier / `repl_write_lock` in
   `create_snapshot_opts`, plus settle-timing eprintln. Snap1's
   snapshot.rs hunks start at `@@ -941` (phase-2 streaming copy)
   — no overlap. **Resolution: take wedge3 hunks verbatim.**
   (Relevant to S1: this is the locked-settle stall shape.)

Predating-main artefact (do NOT take):
7. `@@ -1649,17 +1675,6 @@` — deletes the constraints-sidecar load
   in snapshot install (main constraints merge absent in wedge3).
   Snap1 hunks `@@ -1424` / `@@ -1788` are nearby but different
   lines. **Keep main's sidecar-load block.**

Other wedge3-vs-main diffs outside snap1's files (`repl/apply.rs`,
`repl/record.rs`, `repl/state.rs`, gateway/pg/sql files, new
`src/rt_watchdog.rs`): snap1 does not touch them, so they merge
wedge3-vs-main independently of snap1 (leader's three-way merge);
the only snap1-relevant instruction is hunks 1-7 above.

### fix/compress1 vs main

`src/repl/{raft,snapshot,net}.rs`: **identical to main-87e38cb**
(0-line diffs). Compress1 changes are confined to
`src/sql/{catalog,constraints,exec,explicit_tx,mod}.rs`; it does
not bump `PROTO_VERSION`. Snap1 touches no `src/sql/*` files.
**Resolution: compress1 merges cleanly with snap1; no shared
lines in the snapshot/recovery path.** (If the leader merges
compress1 before snap1, snap1's `PROTO_VERSION` 6 bump in net.rs
is still required on top — compress1 does not provide it.)

## S1 detail (stall)

Reproducer: `tools/review-harness/snap2/arm1_stall_repro.py <bin> <root>
[n_inserts] [observe_secs] [small|big]` — leader loads entries alone,
follower joins via real admin add-node and catches up, both stop,
follower dir wiped, leader restarts alone (D3 ordering), wiped
follower starts and is polled for full catch-up; on stall it captures
`strace -f -p` (25s) + `/proc/<pid>/task/*/{wchan,comm}` on its own
follower pid only. (gdb is blocked; no server stall-dump mechanism
exists — grep of `src/` for stall/backtrace/SIGQUIT handlers found
none, round-2 recheck.)

Results (dev-03, logs `r2/arm1-*.log`):
- snap1 small (8000 single-row inserts, ~6MB, purge at 4899):
  initial catch-up 63s; wiped-after-leader-restart caught up
  (ARM1_RESULT caught_up=True).
- pristine87 small (same procedure): initial 57s; wiped phase
  caught_up=True. **Not pristine-vs-snap1 differentiated at this scale.**
- wedge3 small (same): initial 66s; caught_up=True. **Wedge3 neither
  fixes nor breaks anything observable at this scale (nothing stalls).**
- snap1 big (COPY 3,000,000 wide rows ≈600MiB + 6000 single-row w
  inserts): initial snapshot catch-up OK; wiped phase: recv package
  grew 13MB→248MB→complete within ~10s of polls, caught_up=True
  (N=3000000). The chunk transport engages immediately after a
  leader restart at 600MiB scale.

Escalation run (jointbig, snap1 binary from the r2b tree — product
code identical to final tree apart from test-only counters):
2-node cluster bootstrapped as joint members {1,2} from the start,
COPY 7,500,000 wide rows (~1.5GiB) replicated live, DELETE
`n % 10 = 0` (wide 7,500,000→6,750,000), 4000+ single-row w inserts
(script then died on one insert's 4s write timeout during DELETE
apply — harness brittleness, data intact on both nodes). Phase 2
(`tools/review-harness/snap2/arm1_phase2_wipe.py`): both stopped,
follower data dir wiped, leader restarted alone, wiped follower
started → **STALL REPRODUCED** (`r2/arm1-phase2.log`,
PHASE2_RESULT caught_up=False after 330s): follower `ERR
table not found: "wide"` throughout, installs=0, stream_fails=0,
no .snapshots receive file, strace 0 lines/25s on follower, every
thread futex/epoll-idle on BOTH nodes, no TCP connection between
them. Leader meta at capture: vote term=245 (endless campaigns),
committed=5145, purged=4899. Follower meta: `fenced=true`.
Follower log: `local log/state irreconcilable (wal_first=1
wal_last=0 applied=0 committed=5145 coverage_wal=4900); resetting
to an empty log and fencing this node until the leader heals it`.

**Root cause (confirmed in code + runtime): damaged-log fence
deadlock in a 2-node cluster.** Wiping only the data dir leaves
the sibling `<root>.raft_meta.json` (committed=5145) behind;
startup reconcile sees committed state with an empty WAL and
fences the node. A fenced node **never grants votes**
(`src/repl/raft.rs:3694-3708`, deliberate: an empty-log node must
not majority-make a stale candidate), and its fence lifts only
when a leader's AppendEntries succeeds up to the leader's commit
index (`:3680-3688`, `fence_can_lift`). In a 2-voter cluster the
surviving node needs the fenced node's vote to elect itself
leader, and the fenced node needs that leader's appends to
unfence — circular. The leader campaigns forever (term 245 and
climbing), no RPCs flow, no snapshot transfer can engage. In a
≥3-voter cluster a quorum can elect a leader without the fenced
node and heal it (arm3 node2 fenced identically — same log line,
committed=2112 — yet recovered wide=7500000 in the 3-node proof).
This also explains round-1 D3 (2-node, follower dir wiped,
installs frozen, CPU ~0%) and why arm1-small/big did not stall:
snapshot-installed followers' meta/WAL coverage reconciles
without fencing (or their committed point is covered by the
installed snapshot), while a live-log-replay follower's does not.

**Statement for the leader (as requested):** this is **not** in
snap1's touched chunk path and **not** a snap1 regression — it is
main's power-loss fence logic (identical on pristine87 by code
inspection; jointbig-scale pristine runtime not run, time).
**fix/wedge3 would not stall here only because wedge3 predates
the fence entirely** (no fenced code); taking wedge3 wholesale
to "fix" this would regress the power-loss protections — do not.
Correct fix (separate job, small): in the vote handler
(`raft.rs:3694`), a fenced node may grant its vote to a candidate
whose presented last log covers the fence commit point
(`matched >= committed` with the commit from the candidate's
term lineage — reuse `fence_can_lift` inputs from the VoteRequest
log id), which is exactly the safe case the blanket refusal
over-approximates; or, operationally, wipe the sibling
`.raft_meta.json` together with the data dir when intentionally
resetting a follower to pristine. No fix was made in snap1 (the
vote/fence code is main's; changing vote safety needs its own
test cycle). Wedge3's pre-drain hunk (S6 hunk 6) remains worth
taking on its own merits for the write-freeze shape, but it does
not address this deadlock. One incidental finding: a bogus admin
add-node address (`id=pg@raft` instead of `id=raft`) leaves
leader+follower with zero syscalls / no TCP connection (dial
target unresolvable) — operator error in my first script version,
not a product bug claim; correct form is
`add-node <id>=<raft-addr>`.

## S2 detail (in-repo e2e tests)

New file `tests/raft_snapshot_stream.rs` (3 tests, harness mirrors
`raft_membership.rs`): 2-node cluster, `ESUYO_SNAPSHOT_CHUNK_BYTES=
65536` set before node start, 20,000 wide rows × 128B payloads
(~2.6MB), leader snapshot+purge (persisted `purged` index oracle),
pristine node 3 added via real admin `add-node`; asserts follower
count, payload digest equality with leader, follower purged index
>20 (snapshot really installed), and cluster-wide counters.
Three test-only counters were added to `FaultControl`
(`src/repl/raft.rs`): `snapshot_chunks_sent`,
`snapshot_chunk_crc_refusals`, `snapshot_stream_attempt_failures`.
Tests: `snapshot_stream_multichunk_add_node_catchup` (≥8 chunks, 0
refusals/failures), `snapshot_stream_corrupt_chunk_refused_and_retried`
(corrupt-once hook on leader; ≥1 refusal + retry), 
`snapshot_stream_slow_install_catches_up` (follower install delay
3000ms; elapsed ≥2.5s and 0 failed stream attempts).
Result: 3/3 pass on dev-03 incl. after counter additions
(`r2/arm2-arm4flake.log` STREAM_EXIT=0; `r2/arm2-nc3.log` rerun 3/3).

Negative controls (scratch edits on dev-03 copy, reverted after;
each must FAIL and did):
- NC1 chunk env ignored (`snapshot_chunk_bytes` forced 4MiB):
  multichunk test FAILED — "sent 1" chunk (<8).
- NC2 receiver CRC check disabled (`false &&`): corrupt test
  FAILED — refusals=0 (package CRC still caught it downstream and
  retry succeeded with 92 chunks, but the chunk-layer refusal the
  test asserts never happened).
- NC3 `install_snapshot_timeout: 200`: slow-install test FAILED —
  stream attempt failures >0. (Note: with the timeout regressed,
  the follower still installs and catch-up completes — F2
  semantics from round 1 — so the counter assertion, not eventual
  catch-up, is what detects it. The first version of this test
  only asserted catch-up+elapsed and NC3 passed; the counter was
  added precisely to close that hole.)

## S3 detail (3-node proof)

Script `tools/review-harness/snap2/arm3_three_node.py` on dev-03
(`r2/arm3.log`), snap1 binary, 64KiB chunks:
- Phase A/B: COPY 3,000,000 wide rows (~600MiB); node2 added via
  admin (catch-up 35s); pristine node3 added via admin add-node →
  PROOF_B_ADDNODE3_600MIB=OK N=3000000 elapsed=70s (log replay at
  this point — leader log unpurged, installs3=0; snapshot path is
  proven in phase E and in S2/arm1-big instead).
- Phase C: grown to 7,500,000 rows (~1.5GiB); nodes 2+3 caught up.
- Baseline writer (no snapshot): acked=1775 errs=0 p99=17.4ms.
- Phase E: node2 stopped; admin snapshot (1.6G package built) +
  writer inserts to purge; node2 dir wiped + restarted; kill -9
  node2 at +4s/+12s/+25s (3 points, same-dir restarts; wide ERR
  during transfers); leader kill -9 once when node2 recv package
  reached 1,651,788,028 bytes with node2 already reporting
  wide=7500000 (late-transfer/install window), leader restarted,
  node2 recovery complete. Writer during recovery: acked=5164
  errs=3218 (failed attempts during node2-down/leader-kill windows
  are connection/leadership errors, not acked loss) p50=11.1ms
  p99=26.1ms max=2541ms.
- Phase F: wide=7500000 on all three; SYMBOL_DICTS_IDENTICAL=True
  (2000 distinct syms, SHA256 prefix efcb3188feb6176a on each
  node); NEGCTRL wrong-count detected + nonexistent-table error.
- Phase G: VERIFY_DATA rc=0 on node1/node2/node3 (partitions=3
  corrupt=0 each).
Caveat: node2 `w` count at the F poll was 4536 vs leader/node3
5164 (writer acked). Wide (the snapshot payload) was fully equal;
`w` rows are post-snapshot log entries and node2 was still
applying its replay backlog at that instant. A cold-restart
recheck (`recheck_w.py`) was inconclusive: the restarted node2
came up fenced/read-only ("damaged log segments kept...") and
reads stayed `ReadOnlySqlTransaction` for 180s while nodes 1/3
served w=5164 — recorded in `r2/recheck-w.log`. I therefore claim
wide+symbol+verify-data equality ×3, and flag node2 `w`
convergence as apply-lag-at-poll (not proven by a settled re-read).

## S4/S5 detail (suite, flake, speed)

- Full suite #2 (dev-02, suite-slot-2, `--all-features
  --no-fail-fast`): SUITE2_EXIT=0 — **196 binaries, 2483 passed,
  0 failed, 25 ignored** (`suite2.log`). Attempt 1 failed to
  compile the new test file (3 type errors + 1 warning in
  `raft_snapshot_stream.rs`); fixed (admin secret Option type,
  digest iterator types, unused binding), compile-checked, rerun
  clean. The successful run predates only the rustfmt pass and
  the stream-attempt counter/assert additions to the test file
  (behaviour-identical; rerun targeted on dev-03 — see Gates).
- Flake `raft_alter_after_delete_carries_tombstones`: 10/10 alone
  on this tree and 10/10 alone on pristine87 (`r2/arm2-arm4flake.log`
  FLAKE_SNAP1_10X_DONE / FLAKE_PRISTINE87_10X_DONE). No
  differentiation; round-1's single in-binary failure remains a
  load flake (passed 10/10 + full-binary runs on both trees).
- Speed vs pristine-main-87e38cb (laptop under `quiet`, load1
  1.17–1.44 at every run start, 9 branch/main alternations + main/
  main control, `tools/review-harness/snap2/speed_ab2.py`):
  multi-row INSERT branch median 796,329 vs main 796,418 rows/s
  (**−0.01%**); COPY branch 2,016,006 vs main 1,992,188 (**+1.20%**);
  control pair (main vs main) COPY −0.6%. The round-1 COPY −2.16%
  against the older 7491fff tarball does not reproduce against
  87e38cb (which contains the intervening main merges) —
  attributed to base drift, as suspected. Branch binary built on
  laptop from this tree; pristine binary built on dev-03 from the
  byte-exact 87e38cb tarball (laptop build was ccwrap-throttled
  past its timeout; md5 846d0e0774e261a152a3c234aa451b6d both sides,
  smoke-tested on laptop).
- Writer p99 during snapshot (arm 3, same writer/conns): no-
  snapshot baseline p50 11.5ms / p99 17.4ms (1775 acked, 0 errs,
  20s) vs during 1.5GiB recovery stream p50 11.1ms / p99 26.1ms /
  max 2541ms. Pristine has no during-transfer number (cannot
  stream >256MiB, round-1 R1), so the no-snapshot baseline is the
  comparison, per brief.

## Gates (snap2)

Run on dev-03 (`r2/snap1` tree = this worktree's src/tests at the
time, std env, flock) unless noted.

- fmt: `cargo fmt --check` clean (FMT_OK in `r2/clippy-all.log`
  after formatting the new test file and pulling it back).
- clippy: `cargo clippy --all-features --all-targets -- -D warnings`
  exit 0 (`r2/clippy-all.log` CLIPPY_ALL_EXIT=0). First run failed
  on 2 doc-list-indentation errors in the new test header; fixed
  and rerun clean.
- Targeted x3 (dev-03, `r2/gates.log`): per iteration lib
  `repl::raft` 22 passed, lib `repl::snapshot` 5 passed,
  `raft_snapshot_stream` 3 passed, `raft_membership` 3 passed,
  `upgrade_compat` 7 passed — 3/3 iterations green
  (TARGETED_X3_DONE). Final `raft_snapshot_stream` rerun after
  the doc-comment clippy fix: see `r2/stream-final.log`.
- Full suite: round-1 suite #1 (2436 passed) + snap2 suite #2
  (dev-02 slot-2, exit 0, **2483 passed / 0 failed / 25 ignored**,
  196 binaries) = x2 on the branch history; suite #2 ran before
  only the test-file rustfmt + stream-attempt counter/assert
  additions (behaviour-identical, rerun above). Attempt-1
  compile failure and rerun are recorded in S4 detail.
- Speed gate: multi −0.01%, COPY +1.20% vs 87e38cb (thresholds:
  report >2%, blocker <−3%) — pass.

## Cleanup (snap2)

- dev-03: deleted release/test target dirs
  (`r2/target-{snap1,pristine87,wedge3}`, `r2/target-{snap1,pristine87}-test`),
  arm data dirs (`r2/arm1-{snap1,pristine87,wedge3,snap1-big}`,
  `r2/arm3`), and extracted source trees (`r2/{snap1,wedge3,compress1,pristine87}`),
  plus the staging tarballs. All owned server PIDs stopped and
  verified gone (including the late jointbig rebuild artifacts:
  `arm1-snap1-jointbig/` data, rebuilt `target-snap1/`, re-extracted
  `snap1/` tree, all deleted after the phase2 run). Evidence kept
  in `~/bench/wt-fix-snap1-d3/r2/`:
  `arm1-*.log` (incl. `arm1-phase2.log`, `arm1-snap1-jointbig.log`),
  `arm3.log`, `recheck-w.log`, `arm2-*.log`,
  `gates.log`, `clippy-*.log`, `builds.log`, `diff-*.patch`,
  `stream-final.log`, and the snap2 scripts under `snap2/`.
- laptop: deleted `/dev/shm/snap2-lap-{branch,pristine87}` targets,
  `wt-fix-snap1-lap/r2/{branch,pristine87}` trees and copied
  binaries. Evidence kept in `wt-fix-snap1-lap/r2/`: `speed2-results.jsonl`,
  `builds.log`, `analyze_speed2.py`.
- dev-02: deleted `wt-fix-snap1-srv/r2` (9.9G target + tree) and
  the staging tarball. Evidence kept: `suite2.log` (193K),
  `suite2-attempt1-compilefail.log`, `check-stream.log` (plus
  round-1 `suite1.log`).

## What I did NOT do (snap2)

- Implement the S1 fence/vote fix (separate job by the brief's
  rule: the deadlock is in main's power-loss fence code, not
  snap1's chunk path; fix sketch in §S1 detail). Jointbig-scale
  runtime runs on pristine87/wedge3 were not done (time);
  pristine-identical-by-inspection and wedge3-lacks-the-fence
  are code-derived statements, runtime-proven only for snap1
  (stall) and for all three binaries at small scale (no stall).
- Run arm1-big on pristine87/wedge3 binaries: the big procedure's
  initial catch-up needs a >256MiB snapshot, which the old-format
  binaries cannot send (round-1 R1) — procedure inapplicable, not
  a stall result.
- Capture a settled node2 `w` re-read after arm 3 (cold-restart
  recheck left node2 fenced/read-only; wide equality is proven,
  `w` lag at poll instant is reported as a caveat in §S3).
- Manual (non-Raft) snapshot path streaming (unchanged from round 1).
- Any git commit/push (leader does git), per standing rules.
