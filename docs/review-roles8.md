# Independent security review — round 8 (`review/roles8` = `fix/roles7` + current main)

Reviewer: independent review (Hy4). Date: 2026-12-17. Started `date -u` 11:49:14 UTC.
Target HEAD `2ba10ce` (merge of `42aa926` roles-round-8 into `fix/roles7`).
No product source was edited: only `docs/review-roles8.md` and
`scripts/review_roles9/**`.

Runtime: server `miguel@192.168.5.40:~/bench/wt-review-roles8-srv`
(release build of this exact worktree, `CARGO_TARGET_DIR=.../target`,
PG 18.7 oracle on 22100), own loopback ports 22100–22123; laptop
`agent@192.168.5.56:~/bench/wt-review-roles9-lap` (`~/bench/run/quiet`,
release builds in `/dev/shm/roles9-target`, ports 22141/22142).
All servers/processes were started under `timeout`; harnesses, raw JSON
and gate logs are in `scripts/review_roles9/` and on the server in
`~/bench/wt-review-roles8-srv/review9/`.

## Verdict: **NO-GO**

Deciding evidence: multi-row `INSERT … VALUES` is reproducibly
**+8.1 % slower than main** on the laptop under `~/bench/run/quiet`
(7 alternations, ≥5 s per measurement); a targeted bisect shows the
cost is a new per-expression AST walk on every statement. Per the
task's rule ("a reproducible regression above 3 % is a NO-GO until
fixed") this blocks the merge. R8-1, R8-2, R8-3 and R8-4 fixes all
verified on the new tree with independent probes; no privilege
escalation or write bypass was reproduced. Same-class audit found no
new privilege decision with the old "missing row = safe" bug. A
pre-existing availability finding (R9-1) was also confirmed.

## Findings

### R9-1 (MEDIUM, availability; pre-existing) — `ALTER ROLE esuyo` without PASSWORD strands the bootstrap login

`ensure_real_role` synthesises a catalog row with an empty verifier when
a superuser runs a non-password `ALTER ROLE esuyo …`. From that moment
`catalog_role("esuyo")` takes precedence over the configured
`--password-file`, so the configured bootstrap password stops working
and no SCRAM verifier exists. PG 18.7 keeps the password after
`ALTER ROLE … CONNECTION LIMIT`. Evidence:
`probe9_materialize.json` (`before_login=ok`, `alter_connlimit=ok`,
`after_login_configured_pw=err/28P01`, `pg_after_login=ok`). Not
introduced by round 8 (`roles.rs:4474-4513` unchanged); in a SCRAM
cluster whose only superuser is the bootstrap this is a lockout until
an operator changes the password file. Fix direction: carry the
configured verifier into the synthesised row (or keep the
password-file fallback when the catalog verifier is empty).

### R8-1 (CRITICAL) — verified fixed

`can_admin_role` now resolves the target through `role_def_in`
(`roles.rs:3700-3712`); the membership-grant gate and CREATE ROLE
`IN ROLE/ROLE/ADMIN` use the same effective definition
(`roles.rs:4142-4165`, `5237-5249`). Independent probes
(`probe9_bootstrap.json`, 43 OK / 5 INFO / 0 FAIL) on a fresh server:
as a `CREATEROLE` role, PASSWORD (lower/upper/quoted), SET/RESET,
RENAME, DROP, NOSUPERUSER/NOLOGIN, GRANT/REVOKE membership and
`WITH ADMIN OPTION`, `CREATE ROLE … IN ROLE/ROLE/ADMIN esuyo`,
`SET ROLE`, `SET SESSION AUTHORIZATION` all returned 42501,
exactly as PG 18.7 for the analogous superuser. The same holds
after the bootstrap is materialised by a superuser and after a
superuser renames it (both the renamed row and the resurrected
virtual name are protected); a second superuser created by the
bootstrap is likewise untouchable by CREATEROLE. Legitimate
CREATEROLE administration of non-superusers still works.
`ALTER TABLE … OWNER TO esuyo` by the owning CREATEROLE is refused
42501 `must be able to SET ROLE "esuyo"` (`probe9_owner.json`);
`DROP OWNED`/`REASSIGN OWNED` are parse-refused (42601), safe.
Gateway path (`probe9_gw.json`, 22 OK / 2 client-side artefacts / 1
INFO, rechecked clean): all bootstrap DDL through the gateway 42501,
and the backend `esuyo`/`bootpw` credential still works afterwards.

### R8-2 (LOW) — verified fixed

`ARRAY(subquery)` gate is now AST-based with tainted-CTE tracking, and
the planner privilege-checks a non-degraded ARRAY subquery. Probes
(`probe9_sql.json`, 19/19 agreement with PG): direct, derived-table,
CTE, nested/transitive CTE, virtual-name-shadowing CTE, recursive CTE,
LATERAL, EXISTS-hidden, scalar-hidden, UNION, WHERE-nested,
UPDATE … FROM, RETURNING, view and column-list-view shapes all agree
with PG 18.7 (denials carry 42501; unsupported shapes 0A000). Catalog
degrade still works for superuser and for a column-limited role.

### R8-3 (LOW) — verified fixed, quote/comment-aware

`probe9_gw.json`: `COPY … TO STDOUT` (table, parenthesised query,
string literal containing `FROM`/`TO STDOUT`, dollar-quoted string,
leading block comment) succeeds for a SELECT-only gateway role;
`COPY … FROM STDIN`, `FROM STDIN -- TO STDOUT`, `FROM STDIN /* TO
STDOUT */`, `TO '/tmp/…'`, `TO PROGRAM 'cat'` and `SUBSCRIBE … TO
STDOUT` are all refused and the table stayed unchanged
(`count=2,min=1,max=2`). Quoted identifiers are skipped by the
scanner by construction (`top_level_words` handles `"`), and
`COPY "from" TO STDOUT` returned backend `42501 permission denied
for table from`, not the gateway's "read-only at the gateway" error —
i.e. the quoted identifier did not fake a `FROM` direction. Two
initial FAILs were
psycopg pipeline/COPY-protocol artefacts; both re-verified on clean
sessions (`ok`).

### R8-4 — verified fixed

`r8_roles_persist_failure_rolls_back` passed (debug, server, RC=0).
Server/WAL-mode injection (`probe9_persist_srv.json`): with a directory
in place of `.roles`, or a read-only data dir, the server exits at
startup with a clear error (`Is a directory (os error 21)` /
`Permission denied (os error 13)`) instead of silently continuing;
after restore, new role DDL works, `.roles` starts with
`ESUYO-ROLES-V1`, `admin verify-data` RC=0. Engine-level ENOSPC /
directory / read-only cases and the "later DDL works" property are
covered by the durable test. At the wire layer an engine persistence
error maps to SQLSTATE `XX000` (`src/pg/mod.rs:2442`), though the test
helper classifies it only as `"other"` at engine level — I did not
wire-inject an engine-level ENOSPC because server mode commits via
WAL. Raft follower with `.roles` replaced by a directory
(`raft9.json`): the follower fail-stops on WAL apply with
`Is a directory (os error 21)` (no silent divergence); after removing
the directory and restarting, its `.roles` md5 converges with the
leader, `verify-data` RC=0 on all three nodes, and the new role logs
in on every node.

## Same-class audit (every role lookup / superuser decision)

| Site | Behaviour for bootstrap with no catalog row | Verdict |
|---|---|---|
| `can_admin_role` target (`roles.rs:3710`) | effective `role_def_in`, virtual → superuser | fixed, probed 42501 |
| `stmt_grant_membership` target (`roles.rs:5247`) | effective def; non-admin CREATEROLE cannot grant superuser membership | fixed, probed |
| `CREATE ROLE IN ROLE/ROLE/ADMIN` (`roles.rs:4160`) | effective def; non-superuser refused | fixed, probed |
| `ensure_real_role` (`roles.rs:3682`) | synthesises virtual row with superuser=true | safe; see R9-1 for verifier |
| `role_def_in` / `all_role_defs_in` (`roles.rs:2268/2288`) | explicit bootstrap synthesis | safe |
| `identity_for_session` / `identity_for_owner` (`roles.rs:2992/6756`) | patch `superuser=true`, insert bootstrap into effective set | safe |
| `effective_set` (`roles.rs:713`) | raw catalog get → virtual bootstrap under-reports (superuser=false) | safe direction (compat note only) |
| `has_table_privilege`/`has_column_privilege` (`expr.rs:3884`) | builds snapshot via `effective_set`; virtual bootstrap under-reports | safe direction |
| `pg_has_role` (`expr.rs:4055`) | explicit `user == bootstrap_user && no row` synthesis | safe |
| `pg_roles`/`pg_authid` `is_superuser` (`pg/mod.rs:719`) | `role_def(user)` synthesizes | safe |
| `SET ROLE` / `SET SESSION AUTHORIZATION` (`roles.rs:4657/4713`) | existence via `role_def`; membership via `is_member_of_any_inherit` | safe after grant fix; pre-fix catalogs with a granted `esuyo` membership keep it (data remediation) |
| `role_auth_info_string` / gateway `has_write` (`roles.rs:3427`) | `role_def` + effective set | safe |
| `esuyo_role_verifier` (`roles.rs:3789`) | superuser-only check before disclosure | safe (R7 held, unchanged) |
| `current_setting` (`expr.rs:3850`) | session GUC value, no role lookup | safe |
| `pg_stat_activity`, `pg_cancel_backend`/`pg_terminate_backend` (`sessions.rs:259`, `expr.rs:4313`) | session-user equality, no bootstrap special case | safe (more restrictive than PG) |
| `BACKUP` (`roles.rs:7308`) | `require_superuser`, no catalog lookup | safe |
| `COPY PROGRAM`/file COPY | gateway classifies Write; wire privileges enforced | safe (probed) |
| `CREATE EXTENSION` | no SQL role lookup; unsupported | safe |
| memory-limit override (`SET esuyo_query_memory_limit`) | session-local GUC, no role lookup | safe |

## Round-7 skipped items now completed

* 100-round DDL/login race (`stress9.json`): 100 rounds, 0 errors,
  0 missing roles, no stuck threads.
* 100× kill-9 during role DDL: 0 bad starts, 0 malformed `.roles`,
  0 missing file, mode 0600, base role survived, `admin verify-data`
  RC=0.
* 3-node Raft (`raft9.json`): role DDL replicated; leader kill mid-DDL
  did not commit; new leader accepted DDL and the new role logged in
  on every node; killed node restarted and md5 converged; follower
  `.roles` failure fail-stops and recovers (above).
* Crafted-verifier storm (`sasl9.py`): iterations 0/1/4096/4294967295,
  1 MiB salt, short keys accepted at CREATE and failed login in
  ≤0.02 s; bad-base64 salt/key refused 22023; server responsive
  (≤0.02 s) after every case.
* Real-client SASLprep: psql/libpq 18 NFC/NFD/fullwidth all ok, wrong
  password refused; psycopg 3.3.10 NFD/fullwidth ok; pgjdbc 42.7.4
  NFC/NFD/fullwidth ok. tokio-postgres client binary not available
  under `~/bench/tools` — not run.

## Speed vs main (deciding gate — NO-GO)

Laptop `~/bench/run/quiet`, load <2 at start, freshly built release
binaries (this branch from this worktree, main from the author's
`src-main` tar with no fix markers), 7 alternations A/B,B,A…, each
measurement ≥5 s (fixed op count), superuser session. Results
(`timings9.out`, `timing9_*.json`; medians in seconds):

| workload (fixed count) | branch | main | delta |
|---|---|---|---|
| single-row INSERT, autocommit (100k) | 6.797 | 6.720 | **+1.1 %** |
| multi-row INSERT 1000 rows × 5000 (5M rows) | **4.639** | **4.290** | **+8.1 % — NO-GO** |
| executemany INSERT (500k rows) | 6.371 | 6.357 | +0.2 % |
| COPY IN (10 × 1M rows) | 4.407 | 4.410 | −0.1 % |
| point SELECT (4000) | 6.047 | 6.004 | +0.7 % |
| aggregate (20 full scans) | 6.380 | 6.542 | −2.5 % |

All seven multi-row rounds are slower on the branch
(4.460–4.711 s) than every main round (3.787–4.368 s): no overlap,
so the +8.1 % is reproducible, not noise. Single-row INSERT,
executemany, COPY, point and aggregate are at parity. The branch's
multi-row measurements were 4.46–4.71 s (slightly under the 5 s
target), so I repeated the workload at 7000 batches × 1000 rows
(branch 6.469–6.892 s, main 5.532–5.930 s — both ≥5 s, again no
overlap) with the author's prebuilt binaries (their source tree is
byte-identical to this HEAD for `src/`, verified with `git diff
42aa926 HEAD -- src/`): median **6.634 s vs 5.630 s = +17.8 %**.
Both independent runs exceed the 3 % gate.

**Where the time goes / what must change.** `perf` is unusable on the
laptop (`kernel.perf_event_paranoid=4`), so I bisected by workload
shape (`bisect9.py`, 3 alternations, 300 statements each, no source
edits): `INSERT … VALUES` with 1000 rows takes 0.275 s on the branch
vs 0.209 s on main (**+31.6 %**), while `INSERT … SELECT` over a
1000-row source table is 0.151 s vs 0.148 s (**+2.0 %**, parity).
The slowdown therefore scales with the number of value expressions
in the statement, not with privilege checks, locks or row
materialisation. The only new per-statement work on this path is
`tainted_cte_names(engine, stmt)` in `rewrite_statement`
(`pg_compat.rs:1329`), which calls `walk_query_read` over **every**
expression of the statement (`pg_compat.rs:4919-4923`) even when no
CTE or `ARRAY(subquery)` exists. Fix: compute the tainted-CTE set
lazily — skip `tainted_cte_names` (or at minimum its expression walk)
when the statement has no CTE definitions / no `ARRAY(subquery)`
function — while keeping the R8-2 CTE-shadowing and nested-expression
regression tests green. Re-measure multi-row INSERT (must be ≤3 %)
before merging.

## Gates

All from `gates9.out` (server, `CARGO_BUILD_JOBS=6`,
`RUST_TEST_THREADS=6`, `flock -s` around every cargo command):

| Gate | Result |
|---|---|
| `cargo fmt --all -- --check` | RC=0 |
| `cargo clippy --all-features --all-targets -- -D warnings` | RC=0 |
| targeted `roles/auth_hardening/pg_protocol/memlimit/set_validation` pass 1 | RC=0 (4/13/39/57/2) |
| targeted pass 2 | RC=0 (identical) |
| targeted pass 3 | RC=0 (identical) |
| full `cargo test --all-features --no-fail-fast` (suite slot 1) | RC=0 |

Full suite: **2404 passed / 0 failed / 25 ignored** across 194 test
binaries. `fuzz_garbage_connections_do_not_panic_server` passed in the
full run (no 10× rerun needed). Test executables were deleted from my
own target after every test run (`clean_execs`). The single
`r8_roles_persist_failure_rolls_back` re-run also passed (RC=0).

## Limitations / not done

* The R8-4 *pre-fix* wedge was not reproduced by me; the author's
  before-fix reproduction is on record. I verified only the fixed
  tree (durable test + injections).
* Timing uses the author's `src-main` tar (no fix markers) as the main
  baseline, built fresh on the laptop; no independent `main` checkout
  was available in this worker (`git archive`/`clone` blocked).
* The prescribed workload counts were scaled up so every measurement
  is ≥5 s (e.g. single-row INSERT 100k instead of 50k, multi-row
  5000×1000 instead of 500×1000); actual counts are in the JSON.
* Mixed-version Raft (old binary + new binary) not built.
* Pre-fix catalogs containing an `esuyo` membership granted by a
  CREATEROLE holder keep it (operator data remediation out of scope).
* PG oracle `pg_hba.conf` is trust-first; password-auth parity rests
  on the in-repo SCRAM tests and ES-side wire probes.

## Cleanup

* Server: PG oracle stopped with `pg_ctl -m fast stop`; ES 22101 and
  the leader/gateway 22106–22108 killed by port; `ss -ltnp` showed no
  listeners on 22100–22149 and no owned server processes.
  Deleted `~/bench/wt-review-roles8-srv/target` and `run9` (all data
  dirs, pgdata, logs); server disk free 81 G (well above the 20 G
  floor). Harnesses and JSON kept under `review9/`.
* Laptop: all timing/bisect servers exited (no listeners on 22141–
  22144). Deleted `/dev/shm/roles9-target`, `/dev/shm/roles9-run`,
  `/dev/shm/roles9-bisect`, the binary/source copies under
  `~/bench/wt-review-roles9-lap`; `/dev/shm` free 31 G. Logs/JSON kept.
* No git state was mutated; nothing was committed. Leader owns the
  commit and the decision to delay merge for the speed fix.
