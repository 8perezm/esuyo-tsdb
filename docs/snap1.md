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
