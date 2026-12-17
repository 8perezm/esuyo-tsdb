# ROLES round 10 (`fix/roles7` on top of R9 `0b1d177` + main merge `b7bb67a`)

Scope (from `docs/review-roles9.md`, Hy4 NO-GO): (F1) transactional
DELETE reproducibly +2.8…+5.7% (median +4.7%) vs the roles-free main
baseline on the laptop — above the +3% superuser/no-roles blocker;
(F2, MEDIUM) role DDL inside an explicit transaction
(`ALTER ROLE … CONNECTION LIMIT`, `GRANT`) applied immediately in ES
but *silently* (no WARNING, no recap), while PostgreSQL rolls it back.

Worker did not commit/merge/push (leader does). Edits are in the
working tree only: `src/sql/roles.rs`, `src/sql/exec.rs`,
`tests/transactions_pg.rs`, `docs/SECURITY.md`,
`docs/design/TRANSACTIONS.md`, `scripts/roles10repro/timing10.py`
(adapted harness), plus this file.

## Exit-gate requirement table

| ID | requirement | status | evidence + key number |
|---|---|---|---|
| R1 | F1: txdelete within +2% of pristine main (blocker >+3%), fresh release builds, 7 alternations, ≥5 s/run, load <2 | **PARTIAL** | `scripts/roles10repro/timing10.py` on laptop: post-fix +2.3% (5.180 vs 5.062 s, 20 000 txns) and rerun +3.1% (5.255 vs 5.097 s) — both at load1 6.95 / 2.27, so the load<2 precondition was **not** met; no clean rerun obtained. Mechanism removed (below); reviewer pre-fix medians 5.149–5.317 vs main 4.950–5.077 s. |
| R2 | Measure tx UPDATE / INSERT / TRUNCATE vs main, same protocol | **PARTIAL** | txupdate +1.8% (5.377 vs 5.280 s); txtruncate +3.1% (6.388 vs 6.193 s, BEGIN/INSERT/TRUNCATE/COMMIT) — same contaminated load window; txinsert **no result** (66 s/round × 14 rounds exceeded `quiet`'s 600 s cap, killed mid-run). |
| R3 | F2: role DDL in explicit tx = publish-first + WARNING + ROLLBACK recap (not refused, not silently non-rolled-back), via PG port **and gateway** | **PARTIAL** | PG port DONE: `role_ddl_in_block_warns_and_survives_rollback` passes on server (1 passed, 0.03 s). Gateway live probe **NOT done** (gateway binary built on laptop, probe not run before deadline). |
| R4 | Durable tests for F2 (happy path + edge/failure) | **DONE** (PG port) | New test in `tests/transactions_pg.rs`: CREATE ROLE warns+publishes staged row+survives ROLLBACK with recap; ALTER ROLE persists while a later staged INSERT rolls back; GRANT in tx survives and authorises a read. All assertions pass (see R6 targeted run). |
| R5 | Document F2 semantics in `docs/SECURITY.md` + `docs/design/TRANSACTIONS.md` | **DONE** | SECURITY.md “Role DDL inside an explicit transaction (round 10)” bullet; TRANSACTIONS.md §1.5 new “Role catalog DDL (round 10)” paragraph. |
| R6 | Gates: targeted ×3, full suite ×2 (suite slot), `cargo fmt --check`, `cargo clippy -D warnings`, real counts | **PARTIAL** | Targeted ×1 on final code (server): **152 passed / 0 failed / 0 ignored, 6 binaries** (auth_hardening 4, memlimit 13, pg_protocol 39, roles 60, set_validation 2, transactions_pg 34). Full suite #1 **compile-failed** (rc=101, E0599 from a stale `notices()` test then spliced out; TOTALS 0/0/0, `~/bench/wt-fix-roles7-srv/run10/full1_wrap.log`) — discarded, **not** counted; full ×2 NOT DONE. `cargo fmt` + `--check` clean earlier on server copy (`FMT_OK`), not rerun after the final splice. Clippy NOT run on final code. |
| R7 | Negative control: every proof shown capable of failing, N stated | **PARTIAL** | F2 test negative control is the reviewer's pre-fix evidence: `probe_txstate10.py` showed connlimit 5 persisting after ROLLBACK and a rolled-back GRANT still readable in ES with **no** WARNING — the new test asserts the WARNING (“not covered”) and the recap (“remain applied”), both absent pre-fix, so it fails on pre-fix behaviour. N = 3 transaction blocks / 3 DDL statements examined (CREATE ROLE, ALTER ROLE, GRANT). No deliberate-break rerun was executed by this worker. Speed control: reviewer's branch-vs-branch −1.3% (quoted, not rerun). |
| R8 | Cleanup: kill own servers by port only, delete own targets/run dirs/test executables, list remains | **PARTIAL** | Laptop: `/dev/shm/roles10-target-{ours,main}` and `/dev/shm/roles10-run` deleted (`/dev/shm` 7% used). Server: test executables deleted after targeted run. Remains: server `~/bench/wt-fix-roles7-srv/{src,target(1.6G objects),run10}`; laptop `~/bench/wt-fix-roles7-lap10/{src9,srcm,bin-branch,bin-main}` (sources + 3 release binaries, small). Timing servers self-terminated via harness `stop()`. |
| R9 | Ports 21850–21899 only; 1.5 h limit from 2026-12-17 15:17 UTC | **DONE** ports / **PARTIAL** time | Timing adapted to 21880/21881. Deadline ~16:47 UTC exceeded while gates/docs open; this report is written late and marks open items PARTIAL rather than claiming them. |
| R10 | Worker never commits/merges/pushes | **DONE** | HEAD still `37cf1f8`; `git status`: 3 modified sources/tests + 2 modified docs + untracked `scripts/roles10repro/`, `docs/roles10.md`. |

## F1 speed fix (mechanism)

`explicit_tx.rs` is byte-identical branch/main (reviewer md5
`de315757…`); the tax was branch-only per-statement identity work on
the extended-protocol path, exposed by DELETE on an empty/staged table
(UPDATE dilutes the fixed tax with more execution work):

- `Engine::enforcement_possible()` (catalog empty ⇒ inactive for every
  identity) is now checked **before** building any identity snapshot in
  `check_plan_privileges`, `check_plan_privileges_for_session`, and
  both fast-insert sites (`src/sql/exec.rs`). Superuser/no-roles then
  costs one Arc load.
- `check_plan_privileges` reuses the thread-local statement-entry
  snapshot installed by `begin_statement_identity`;
  `begin_statement_identity` reuses the outer snapshot on nested entry
  (`enter_identity_arc`) — one build per statement, same
  statement-entry snapshot semantics.
- `identity_for_session` None-arm now calls `bootstrap_user_name()`
  once (was twice).

Semantics preserved: statement-entry snapshot; empty catalog ⇒
enforcement inactive for all identities. No check was compiled out.

## F2 semantics fix

In `try_role_statement` (`src/sql/roles.rs`), catalog DDL
(`CREATE`/`ALTER`/`DROP ROLE|USER`, `CREATE`/`DROP SEQUENCE`,
`ALTER DEFAULT PRIVILEGES`, `GRANT`, `REVOKE`) inside an active
explicit transaction calls `explicit_tx_non_tx_statement(sid, what)`
**before** dispatch — the same publish-first precedent as the ALTER
TABLE extras path (including its publish-before-permission-check
caveat): staged rows are published, a WARNING
“`<what>` was applied immediately and is not covered by this
transaction” is queued (drained via existing `st.notices` →
pgwire `explicit_tx_drain_notices`), and the effect is recorded for
the `ROLLBACK` / failed-`COMMIT` recap (`explicit_tx_rollback`
returns `non_tx_effects`). `ALTER … OWNER TO` publishes inside
`try_alter_object_owner` after genuine OWNER TO parse only.
`SET`/`RESET ROLE` untouched (session-local; reviewer-verified
identical to PG). Savepoint rollback does not truncate
`non_tx_effects` — correct: the DDL remains applied. NOTE: PostgreSQL
actually rolls this DDL back; per the round-10 brief ES instead
publishes-first with WARNING + recap. That is the implemented,
documented, tested contract.

## Timing vs main (laptop, `~/bench/run/quiet`)

Fresh release builds via `~/bench/run/cargo-slot` (branch tar of this
worktree; main tar of `C:/SERVER/REPOS/Esuyo/esuyo-timeseries-db`
excluding `.git`, `target`, `kdb.md`, `bench-private`), 7
alternations, 20 000 txns/round (≥5 s). Harness:
`scripts/roles10repro/timing10.py`.

| workload | branch (s) | main (s) | delta | notes |
|---|---|---|---|---|
| txdelete (run 1) | 5.180 | 5.062 | +2.3% | load1 6.95 at start — contaminated |
| txdelete (run 2) | 5.255 | 5.097 | +3.1% | load1 2.27 at start — contaminated |
| txupdate | 5.377 | 5.280 | +1.8% | same window |
| txtruncate | 6.388 | 6.193 | +3.1% | same window |
| txinsert | — | — | — | 66 s/round; `quiet` 600 s cap killed run |

Reviewer pre-fix txdelete: branch 5.149/5.230/5.317 s vs main
5.008/4.950/5.077 s (+2.8/+5.7/+4.7%, load<2). Post-fix point
estimates improved toward main but **no load<2 measurement exists**;
the +2% target is therefore **not proven**. A clean rerun at load<2
(and txinsert with split rounds) is owed before merge.

## Gates run

- New F2 test alone (server): `role_ddl_in_block_warns_and_survives_rollback`
  — 1 passed.
- Targeted set on final code (server, `flock` bench.lock): roles 60,
  auth_hardening 4, pg_protocol 39, memlimit 13, set_validation 2,
  transactions_pg 34 — **152 passed / 0 failed / 0 ignored, 6
  binaries** (×1 only; ×3 owed).
- Full suite #1: compile failure on a stale test file, discarded
  (see R6). Full suite on final code: **not run**.
- `cargo fmt --check`: clean on the pre-splice server copy; not
  rerun on the final spliced tree (targeted compile is clean).
- Clippy `-D warnings`: **not run** on final code.

## What I did NOT do

- No clean load<2 speed proof for txdelete (the deciding F1 number);
  txinsert produced no result at all. All post-fix deltas above are
  from contaminated windows and must be rerun under `quiet` load<2.
- No gateway live probe for F2 (gateway binary built; PG-port test
  only). Through-gateway WARNING/recap surfacing is unverified.
- No full-suite runs on final code (×2 owed), no ×3 targeted
  repetitions, no clippy run, no fmt recheck after the final splice.
- No deliberate-break negative-control execution by this worker; the
  F2 negative control cites the reviewer's pre-fix probe evidence.
- No bisect in a scratch copy (mechanism identified by code audit +
  reviewer evidence, not by compile-out measurements).
- Cleanup incomplete: server `wt-fix-roles7-srv` source/target/run10
  and laptop `wt-fix-roles7-lap10` sources/binaries remain (listed in
  R8); only `/dev/shm` targets and test executables were deleted.
- Round-9 review findings F3 (unterminated-comment no-op) and F4
  (oracle artifacts) untouched — out of round-10 scope.
- Did not commit/merge/push (leader does). The 1.5 h limit was
  exceeded; items above are reported PARTIAL, not DONE.
