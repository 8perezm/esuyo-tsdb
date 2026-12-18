# Independent security review — round 9 (`review/roles9` = `fix/roles7` merged with current main)

Reviewer: independent review (Hy4). Started `date -u` **2026-12-17 13:48:50 UTC**;
report written 15:00 UTC (within the 2 h budget). Target HEAD `b7bb67a`
(round-9 change `0b1d177` on top of the R8 tree and the transactional-DML
merge). No product source was edited: only `docs/review-roles9.md` and
`scripts/review_roles10/**`.

Runtime: server `miguel@192.168.5.40:~/bench/wt-review-roles9-srv` (release
binary of this exact worktree, `CARGO_TARGET_DIR=.../target`, PG 18.7 oracle
on 22251 from a fresh `--locale=C` data dir with scram-first `pg_hba`,
ES SCRAM 22252, trust 22253, md5 22256, cleartext 22257, leader 22254,
gateway 22255, restart 22258/22259); laptop
`agent@192.168.5.56:~/bench/wt-review-roles10-lap` (`~/bench/run/quiet`,
release builds in `/dev/shm/roles10-{main,branch}-target`, ports 22260/22261).
Every server ran under `timeout`; all were stopped by their own PID at the
end. Harnesses, JSON and gate logs are in `scripts/review_roles10/` and on
the server in `~/bench/wt-review-roles9-srv/run10/`.

## Verdict: **NO-GO** (one borderline speed finding; all security fixes hold)

Deciding evidence: on the laptop under `~/bench/run/quiet` (7 A/B,B,A…
alternations, ≥5 s per measurement, fresh release builds), **UPDATE/DELETE
inside an explicit transaction is reproducibly slower than the main
baseline**: `txdelete` +5.7 % / +2.8 % / +4.7 % over three independent runs
(median **+4.7 %**, branch 5.317 s vs main 5.077 s on the third run), while a
branch-vs-branch self-control is −1.3 % (so the measurement is sound). Per
the task rule "above +3 % for a superuser/no-roles session is a NO-GO", this
blocks merge until triaged. Important qualification: `explicit_tx.rs` is
byte-identical between branch and main (md5 `de315757…` on both); the gap
comes from `src/sql/mod.rs`, which differs only by the roles integration
(the branch pays the per-statement role interceptor and identity plumbing
that main, which predates the roles module, does not have). It is **not**
caused by the round-9 prefix-scan change, and the decisive R8 blocker
(multi-row `INSERT … VALUES`, +8.1 %/+17.8 %) is fixed: **+0.4 %** here.

No privilege escalation, write bypass, hidden-column disclosure or R9-1
lockout was reproduced. R8-1…R8-4 and the R9-1 fix are verified on this tree.

## Findings

### F1 (MEDIUM, speed — deciding; new combination) — transactional DELETE ~+4.7 % vs main

`timing10.py txdelete` (20 000 BEGIN/DELETE/COMMIT, ≥5 s, 7 alternations):
branch 5.149/5.230/5.317 s vs main 5.008/4.950/5.077 s over three runs
(+2.8 %, +5.7 %, +4.7 %). Round ranges overlap slightly, but the branch
median is consistently above +3 % and the identical-binary control is
−1.3 %. `txupdate` is at parity (−0.1 %). All other prescribed workloads are
within ±2 % (below). Likely cause: the branch's roles integration in
`src/sql/mod.rs` (per-statement interceptor/identity snapshot) absent from
the roles-free baseline; `explicit_tx.rs` itself is unchanged. Not a
correctness or security defect; triage whether the baseline (author's
`main9.tar`, which has no `roles.rs`) is a fair comparator for a roles
branch before treating this as a merge blocker.

### F2 (MEDIUM, compatibility — new combination) — role DDL is NOT transactional in ES

PG 18.7 makes `ALTER ROLE` and `GRANT` transactional. On ES:

* `BEGIN; ALTER ROLE su2 CONNECTION LIMIT 5; ROLLBACK;` → PG keeps the old
  value (`6`); ES leaves `5` (the ALTER applied immediately and was **not**
  rolled back). `probe_txstate10.py` / `txstate10.json`.
* `BEGIN; GRANT SELECT(secret) ON t10 TO ro10; ROLLBACK;` → PG still refuses
  `SELECT secret`; ES now allows it (grant persisted). Direct recheck:
  `pg before err / after_rollback err`, `es before err / after_rollback ok`.

Both DDLs report `ok` at the statement and at COMMIT/ROLLBACK in both
engines, so the divergence is only observable in subsequent state. Only
superusers/object owners can issue these DDLs, so this is an operational /
PG-compatibility surprise, **not** a privilege escalation from an
unprivileged role. Pre-existing architecture (role-catalog mutations are
not staged in `explicit_tx`); not introduced by round 9. `probe_tx10.py`,
`probe_txstate10.py`.

### F3 (LOW, benign divergence) — unterminated `/*` comment accepted as a no-op

`/* x ALTER ROLE su2 PASSWORD '…'` → PG `42601` (unterminated comment), ES
`ok` with an empty command tag, both as `cr10` and `plain10`. Verified no
state change: `su2` does **not** accept the attacker password, so this is a
parser leniency / no-op divergence, not a bypass. Both the old full-`lex`
classifier and `first_two_words` skip an unterminated comment to EOF, so
this is not introduced by the speed change. `sec_cr10.json`, `sec_plain10.json`.

### F4 (INFO, benign) — other oracle/script artifacts in the re-run probes

After granting `CREATE ON SCHEMA public TO PUBLIC` on the PG oracle to match
the R8 setup, `matrix6` has 3 residual SECURITY-classified rows that are
benign: two `SELECT a FROM t6 AS tt(b,a,c) WHERE tt.c=t6.c` shapes (PG
`42P01` invalid FROM-reference after aliasing; ES `ok` for `more6`, who has
full SELECT on t6 — no hidden data), and `ALTER ROLE sela6 SET x=1` (PG
`42704` unknown GUC; ES `ok` no-op). `probe8_sql`'s `setauth_self` fact
expects `err`, but PG **also** returns `ok` for `SET SESSION AUTHORIZATION
plain8` when issued by `plain8` — stale expectation, reclassified OK. These
are not ES security defects; the R8 classification (no escalation) stands.

## Task 1 — security of the prefix classifier (`first_two_words`)

`probe_sec10.py`: 40 escalation shapes × 2 actor roles (`cr10` CREATEROLE,
`plain10` plain) against PG 18.7 and ES SCRAM, each also checking whether
`su2` really accepts the attacker password / a superuser was really created.
Result as `cr10`: **39 OK, 1 SECURITY (F3, benign no-op)**; as `plain10`:
identical. No real escalation. Shapes covered:

* leading `/* */`, `--`, **nested** `/* /* */ */`, **unterminated** `/*`;
* whitespace: tab, NBSP, em-space, **form feed**, **vertical tab**, leading
  `!`/`#`, 10 000 leading spaces — all whitespace/punctuation shapes still
  reach the role checks (ES `42501 must be superuser (or the role itself) to
  alter a role`), i.e. no classifier bypass;
* parentheses, `"ALTER"` quoted keyword, mixed case, `ALTER /*c*/ ROLE`;
* `EXPLAIN` / `PREPARE` / `DO $$ … $$` / `CALL` wrappers, `CREATE OR
  REPLACE ROLE`, `GRANT`/`REVOKE`/`SET ROLE`/`SET SESSION AUTHORIZATION`/
  `RESET ROLE`/`ALTER TABLE … OWNER TO`/`DROP OWNED`/`REASSIGN OWNED`/
  `ALTER DEFAULT PRIVILEGES`/`COMMENT ON ROLE`/`SECURITY LABEL`,
  disguised with `!` or form feed — all refused (`42501`/`42601`/`0A000`);
* multi-statement `SELECT 1; ALTER ROLE …` (plain, `!`, comment-prefixed).

Note: form-feed/vtab/NBSP/em-space shapes return the role-check `42501`,
i.e. the engine normalises them before/independently of `first_two_words`;
the empirical security outcome is correct for all of them. Non-UTF-8 and
NUL-byte query bodies were not sent (psycopg refuses NUL in a query string;
non-UTF-8 cannot be expressed as a Python `str` query) — see Limitations.

**CTE taint (`walk_query_read` removal).** `probe_cte10.py`: 19 shapes as
`ro10` (SELECT(id) only on t10; cannot read `t10.secret`) — scalar CTE,
virtual-name-shadowing CTE (`pg_class`), transitive CTE, EXISTS/ANY/ALL with
CTE inside the expression subquery, LATERAL, derived table, ARRAY with its
own WITH, nested expression subqueries, plus the R8-2 statement-level CTE
shapes. Result **18 OK, 1 AVAIL, 0 SECURITY**: every shape that reads
`secret` is refused `42501` in ES exactly as in PG. The one AVAIL
(`scalar_cte_exists`) is ES being *more* restrictive than PG (PG returns
rows because the ARRAY result is not used; ES refuses the hidden-column
read). No taint shape previously caught by the expression walk is now
missed — the ARRAY gate's subquery-local AST check plus the structural
WITH collection are sufficient.

## Task 2 — restricted roles × transactional DML

`probe_tx10.py` (PG differential, 18 cases) / `probe_txstate10.py` /
`probe_gw10.py`:

* `ro10` (read-only) inside `BEGIN…COMMIT`: `UPDATE`, `DELETE`, `TRUNCATE`,
  `INSERT`, `COPY … FROM STDIN` all fail **42501 at the statement** in both
  PG and ES; COMMIT reports ROLLBACK — privilege is never deferred to COMMIT
  and never skipped. Identical row state afterwards.
* `dml10` (SELECT(id)/UPDATE(id)/INSERT/DELETE): `UPDATE … FROM` and
  `DELETE … USING` reading `secret`, and `RETURNING secret` on UPDATE/DELETE/
  INSERT, all refused at the statement in both engines (ES sometimes with a
  different SQLSTATE — `0A000`/`42804` — but always an error, no hidden data).
* `SELECT … FOR UPDATE`: PG `ok`, ES `42501` (column-grant-indeed
  over-restriction — AVAIL, safe). SAVEPOINT/ROLLBACK TO SAVEPOINT: both
  accept and roll back correctly.
* `SET ROLE ro10` / `SET ROLE su2` (superuser) / `SET ROLE nosuchrole` /
  `RESET ROLE` inside a block: identical SQLSTATE sequences and post-block
  privileges in PG and ES (42501 / 42501 / 22023 / ok). No privilege change
  survives an aborted block.
* Revocation by a superuser between a staged INSERT and COMMIT: both PG and
  ES commit the staged row (2 rows with ids 50/51 present in both) — checks
  happen at statement time, as required. DROP ROLE of the transaction's
  role mid-transaction is refused `2BP01` (dependent grants) in both; the
  staged INSERT still commits in both.
* **F2** (role DDL inside a block is not rolled back by ES) — see Findings.
* Gateway (`probe_gw10.py`): `gwro` with SELECT-only can `SELECT` and `COPY
  … TO STDOUT` (incl. a parenthesised query); `INSERT`, `UPDATE`, `DELETE`,
  `COPY … FROM STDIN`, `SET ROLE` and the same writes inside `BEGIN…COMMIT`
  are all refused `42501` at the gateway; the table stayed `{(1,s1),(2,s2)}`.
  No write smuggling through a transaction block or COPY.

## Task 3 — speed (laptop `~/bench/run/quiet`, 7 alternations, ≥5 s)

Fresh release builds of this worktree (branch) and the author's `main9.tar`
baseline; every measurement under `quiet`, load <2 at the start of each
run. Medians in seconds:

| workload (fixed count) | branch | main | delta |
|---|---|---|---|
| multi-row INSERT 1000 rows × 7000 | 5.645 | 5.622 | **+0.4 %** |
| single-row INSERT autocommit ×100k | 6.916 | 6.793 | +1.8 % |
| executemany INSERT ×200k | 2.509 | 2.498 | +0.4 % |
| COPY IN (10 × 1M) | 4.411 | 4.394 | +0.4 % |
| point SELECT ×4000 | 6.000 | 5.982 | +0.3 % |
| aggregate ×20 (1M rows) | 6.592 | 6.467 | +1.9 % |
| UPDATE in a transaction ×20k | 5.312 | 5.316 | −0.1 % |
| DELETE in a transaction ×20k (3 runs) | 5.149–5.317 | 4.950–5.077 | **+2.8…+5.7 % (F1)** |

The R8 blocker (multi-row INSERT +8.1 %/+17.8 %) is resolved. All prescribed
workloads are within ±2 % except transactional DELETE (F1). Honesty: the
`txupdate`/`txdelete` counts were scaled from 3000 to 20 000 to reach ≥5 s
(3000 gave ~0.75 s); the branch-vs-branch control for txdelete is −1.3 %.

**Role-enforced session** (branch only — main has no roles module, so it
cannot create a role; superuser vs `bench10` with ALL on both tables,
alternated on the same binary):

| workload | superuser | enforced role | overhead |
|---|---|---|---|
| multirow | 5.802 | 5.912 | +1.9 % |
| single | 7.081 | 7.099 | +0.3 % |
| executemany | 2.567 | 2.499 | −2.6 % |
| copy | 4.509 | 4.629 | +2.7 % |
| point | 6.036 | 6.025 | −0.2 % |
| agg | 6.394 | 6.444 | +0.8 % |
| txupdate | 5.388 | 5.395 | +0.1 % |
| txdelete | 5.198 | 5.262 | +1.2 % |

Enforcement overhead is ≈0–3 %; no new role-enforced hot-path tax.

## Task 4 — R9-1 verified (all auth modes + restart)

`probe_r91_10.py`: for **SCRAM, MD5, cleartext and trust**, login with the
configured `bootpw` works before and after `ALTER ROLE esuyo CONNECTION
LIMIT 7`, `VALID UNTIL 'infinity'` and `SET statement_timeout='1s'` (**28
facts OK**); an explicit `ALTER … PASSWORD` replaces it (new works, old
refused); a wrong password is refused; `PASSWORD NULL` clears it (operator
lockout by explicit choice). As `cr10`, all six bootstrap ALTER/RENAME/DROP
forms return `42501` (6 facts OK). The bootstrap may rename and drop itself
(`ok`). `probe_restart10.py`:

* stored password changed, restart with a **different** `--password`:
  stored verifier wins (`StoredNew!Passw0rd1` works, `newbootpw` refused) —
  **PG semantics**, no operator lockout.
* materialised by `CONNECTION LIMIT` with no password change, restart with
  new config: the carried `bootpw` verifier wins, `newbootpw` refused (R9-1
  fix working).
* pure virtual (no DDL), restart with new config: `newbootpw` works, old
  config fails (fallback path intact).

12 rows, all OK/INFO. The gateway path (`probe_gw10.py`) likewise keeps
`esuyo`/`bootpw` working after all three non-password ALTERs.

## Task 5 — probes Ember could not rerun (fresh oracle)

`attack6.py`: **93 OK / 1 AVAIL** (TABLESAMPLE unsupported — safe).
`matrix6.py`: 3164 OK / 31 AVAIL / **5 SECURITY** on the first pass — all
five were oracle-setup artifacts: PG 18 revokes `CREATE ON SCHEMA public`
from PUBLIC by default, so `CREATE TABLE AS`/`CREATE VIEW` by a SELECT-only
role were `42501` in my fresh oracle but `ok` in ES. After
`GRANT CREATE ON SCHEMA public TO PUBLIC` (matching the R8 oracle) the
rerun is 3157 OK / 40 AVAIL / 3 benign SECURITY (F4). Fewer than before, no
real escalation. `probe8_sql.py`: 44 OK / 1 INFO / 1 stale fact (F4).
`probe8_escalate.py`: `ES_createrole_alter_bootstrap_pw = 42501`,
`ES_plain = 42501`, `PG_cr/PG_plain = 42501`, bootstrap login with the
original password still `ok` — R8-1 fix confirmed, **0 SECURITY rows**.
Net: **no genuine SECURITY finding** in any of the four re-runs.

## Task 6 — gates (all on the server)

| gate | result |
|---|---|
| `cargo fmt --all -- --check` | RC=0 |
| `cargo clippy --all-features --all-targets -- -D warnings` | RC=0 |
| targeted `roles/auth_hardening/pg_protocol/memlimit/set_validation/transactions_pg` ×3 | RC=0 each; **151 passed / 0 failed** per run (6 binaries) |
| full `cargo test --all-features --no-fail-fast` (suite slot 2) | RC=0; **2426 passed / 0 failed / 25 ignored** (194 binaries) |
| `fuzz_garbage_connections_do_not_panic_server` alone ×10 | 10/10 RC=0 (no flake) |

Test executables were deleted from my own target after every run (`0`
remaining); server disk free 75 G (well above the 20 G floor).

## What I did NOT do / limitations

* Did not edit product source (out of scope); no commit/merge/rebase/push.
  Leader owns the merge decision.
* Did not send non-UTF-8 or NUL-byte query bodies (psycopg client rejects
  both as Python query strings); a raw-wire fuzz of those exact byte shapes
  remains untested. The whitespace/comment/control-character shapes that
  were testable are all covered.
* The 40-shape classifier matrix was run on the direct PG wire (SCRAM port)
  and against the oracle; only the bootstrap-ALTER, read-only-write and
  SET ROLE subset was replayed **through the gateway**, not all 40 shapes.
* Very long statements were exercised as 10 000 leading spaces (prefix-scan
  control), not as a multi-megabyte statement body; `CREATE FUNCTION` bodies
  were not fuzzed (only a `DO $$ … $$` wrapper was tested).
* The `main` timing baseline is the author's `main9.tar`, whose source has
  **no `roles.rs`** (it predates the roles module), though it does have the
  identical `explicit_tx.rs`. F1 may therefore partly reflect an unfair
  baseline rather than a round-9 regression — flagged, not silently assumed.
* Did not build a pre-round-9 branch binary to bisect F1 to a specific
  commit; did not use `perf` (unavailable on the laptop) — F1 was measured
  by workload alternation and an identical-binary control.
* Single-node laptop timing only; no mixed-version Raft / clustered timing.
* `ALTER ROLE … SET` is a no-op in this engine; its non-transactionality
  (F2) was inferred from the GRANT/ALTER CONNECTION LIMIT state checks, not
  from an observable GUC change.
* Oracle `local` auth is trust; scram-first host auth was used for all
  password-parity checks, as required.

## Cleanup

Server: PG oracle and all ES/gateway servers stopped by their own recorded
PIDs; no listeners remain on 22251–22259. Release binary/target and all
data/run dirs plus logs >100 MB under `~/bench/wt-review-roles9-srv` were
removed; gate logs/JSON kept. Laptop: timing servers exited, both
`/dev/shm/roles10-{main,branch}-target` and `/dev/shm/roles10-run` deleted;
`/dev/shm` back to 11 % used. No git state mutated anywhere.
