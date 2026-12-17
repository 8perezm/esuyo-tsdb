# Independent review round 4 - roles / privileges / auth (runtime, adversarial)

Reviewer: independent security review. Date: 2026-12-15. Target worktree
`review-roles4`, HEAD `a3855a9` ("merge main into fix/roles2"). **No product
source or product tests in the worktree were modified.** All runtime work was
done on `miguel@192.168.5.40` under `~/bench/wt-review-roles4-srv` (loopback
ports 19900-19949), with a private PostgreSQL 18.7 oracle on
`127.0.0.1:19900` (SCRAM, superuser `miguel`/`pgpw`) and release binaries
built from a copy of HEAD. Harness: `scripts/review_roles4/*`; raw outputs
archived under `scripts/review_roles4/results/`.

**Important workaround for runtime testing:** unpatched HEAD `a3855a9` does
not compile (finding R4-1). To run the binaries, only the *server-side copy*
`~/bench/wt-review-roles4-srv/src/src/sql/roles.rs` had two missing
`Expr::AnyAllSubquery` match arms added (in `collect_subqueries` and
`collect_column_refs`). No other source change was made; all privilege/auth
logic tested is HEAD's logic. Gates were run against an unpatched copy of HEAD.

## Findings

### R4-1 (HIGH, build blocker) - HEAD `a3855a9` fails to compile after merging main's correlated-subquery feature

`src/sql/roles.rs:5308` (`collect_subqueries`) and `src/sql/roles.rs:5895`
(`collect_column_refs`) match on `Expr` without covering the new
`Expr::AnyAllSubquery` variant added on `main` (`src/sql/expr.rs:434`). Both
`cargo clippy --all-features --all-targets -- -D warnings` and
`cargo test --all-features --no-fail-fast` fail with `error[E0004]` (exit
101); `cargo fmt --check` passes. Evidence: `results/clippy.out`,
`results/test-unpatched.out`. The branch cannot pass its required gates or
produce binaries until these two exhaustive matches are fixed.

### R4-2 (HIGH, privilege escalation) - Column-privilege list parsing cross-grants privileges

`parse_privilege_list` (`src/sql/roles.rs:3968-4021`) accumulates all
privileges into one `bits` union but keeps only a single `columns` vector
that is overwritten by every `PRIV (...) ` clause. A multi-privilege statement
such as `GRANT SELECT (a), UPDATE (b) ON t TO combo` is therefore stored as
`SELECT|UPDATE` on column `b` only. Runtime differential (`matrix2.out`,
`col:combo:*`, `read:combo:1/14`): the `combo` role can `SELECT b` (and
`SELECT count(*) ... GROUP BY b`) even though it was granted `SELECT` only on
`a` and `UPDATE` only on `b`; PostgreSQL denies `SELECT b` (42501). The
recipient also loses the intended `SELECT (a)` grant. Silent unintended
privilege grant to a column the administrator did not grant SELECT on.

### R4-3 (HIGH, privilege revocation lost) - Concurrent role-catalog mutations lose updates; REVOKE can be resurrected

`mutate_catalog` snapshots the whole catalog, applies the closure, and
`install_role_catalog`/`commit_role_catalog` overwrites the global catalog
without serialization (`src/sql/roles.rs:2126-2217,2949`;
`src/sql/exec.rs:1274`). Runtime (`race_roles.py`, `race.out`):
* 60 concurrent `CREATE ROLE ... LOGIN` connections all returned success
  (0 errors), but only 2 roles existed afterwards (58 missing).
* 120 rounds racing `REVOKE SELECT ON race_t FROM race_r` against an
  unrelated concurrent `CREATE ROLE`: in 1 round the REVOKE was lost and
  `race_r` still read `race_t` after the REVOKE returned success.
The lost-update race also explained a role disappearing during an earlier
concurrent password-parity run. A REVOKE returning success but leaving the
privilege active is a security-relevant race (and CREATE ROLE/TABLE grants
can be silently dropped).

### R4-4 (HIGH, protocol availability) - Extended protocol / prepared statements reject role, privilege and owner DDL

Role/privilege statements are handled in the SQL/exec layer but the pgwire
prepared-statement parse/describe layer (`PgQueryParser::parse_sql` and
`get_result_schema`, `src/pg/mod.rs:3343-3451`, handlers ~7377+) does not
support them. Native simple Query (`Q`) works; extended Parse/Describe,
`psycopg3` `prepare=True`, `psycopg3` auto_prepare, `asyncpg` explicit
prepared statements, and pgjdbc `preferQueryMode=extended` fail. Evidence:
`prepared_gap.py` (`results/prep.out`, `prepared_gap.json`,
`prepared_auto.json`), `asyncpg_gap.py` (`results/asy2.out`,
`asyncpg_prep.json`), `JdbcGap.java` (`results/jdbc.out`):
* Parse fails for `CREATE ROLE/USER` (`42601 ... found: LOGIN`,
  `... found: PASSWORD`), `ALTER ROLE` (`42601 ALTER ROLE is only support for
  PostgreSqlDialect...`).
* Describe fails (`0A000 unsupported SQL: ...`) for `CREATE SEQUENCE`,
  `DROP SEQUENCE`, `DROP ROLE`, `GRANT`/`REVOKE` table and role membership,
  `ALTER DEFAULT PRIVILEGES`, `ALTER TABLE ... OWNER TO` (`unsupported SQL:
  OWNER TO ...` / `DROP of non-table/view objects`).
* `psycopg3` with default `prepare_threshold=5` succeeds on executions 1-5,
  then execution 6+ of `GRANT ...` fails `0A000` and `CREATE ROLE ...` fails
  `42601`, so long-lived admin applications break once statements are
  auto-prepared.
* pgjdbc 42.7.4 extended mode fails both `Statement.execute` and
  `PreparedStatement` for `CREATE SEQUENCE`, `GRANT`, `CREATE ROLE`,
  `ALTER ROLE`, `DROP ROLE`, `ALTER DEFAULT PRIVILEGES`; simple mode succeeds
  (except harness setup noise).
* `asyncpg` with no-arg `execute()` uses simple query and succeeds; explicit
  `prepare`/`fetch` fails the same role/privilege/sequence/owner statements
  (plus `INSERT INTO gap_pt VALUES (2)` via explicit `prepare()` returned
  `42804` with detail not captured; not investigated further).
Working over extended protocol/extended drivers: SELECT/INSERT/UPDATE/DELETE/
TRUNCATE/EXPLAIN/CREATE TABLE/DROP TABLE/CREATE/DROP INDEX/CREATE/DROP VIEW/
CREATE FUNCTION, transaction/session commands, LISTEN/NOTIFY, VACUUM.
(`COPY` via psycopg `.execute()` fails with the client-side
`COPY cannot be used with this method; use copy() instead`.)

### R4-5 (MEDIUM, privilege model) - Superuser attribute is inherited through INHERIT membership; RESET ROLE keeps it

`RoleCatalog::effective_set` (`src/sql/roles.rs:626-655`) sets
`superuser = true` if any transitively inherited member role has the
superuser attribute. PostgreSQL membership only permits `SET ROLE` to assume a
superuser role; the attribute is not automatically inherited (and `RESET
ROLE` returns to the non-superuser login role). Runtime (`superuser_inherit.py`,
`results/suinh.out`, `superuser_inherit.json`):
* PG: `m_inh` (INHERIT member of superuser `su4`) is denied `SELECT
  pg_authid` and `CREATE ROLE` directly (`42501`); after `SET ROLE su4` both
  work; after `RESET ROLE` both are denied again.
* ES: `m_inh` is allowed `SELECT pg_authid` and `CREATE ROLE` directly without
  `SET ROLE`, and remains superuser after `SET ROLE su4; RESET ROLE`.
* ES `m_noinh` (NOINHERIT member) behaves like PG: direct superuser ops
  denied, allowed after `SET ROLE su4`, denied again after `RESET ROLE`.
Any INHERIT membership in a superuser role therefore silently confers full
superuser authority (and `RESET ROLE` cannot drop it).

### R4-6 (MEDIUM, privilege model) - View ACL is ignored; base-table SELECT is enough to read a view

`check_plan_privileges_for` / query privilege expansion resolves a view to
its underlying tables and does not require SELECT on the view itself.
Differential (`matrix2.out`, `read:sel:37`, `allp:37`, `selab:37`,
`inh_sel:37`, `pubr:37`): `SELECT * FROM view v` returns rows in ES for roles
whose only grant is SELECT on the base table `t`; PostgreSQL denies
`42501 permission denied for view`. A `REVOKE SELECT ON view` therefore does
not block roles that still have base-table SELECT.

### R4-7 (MEDIUM, privilege model) - `DELETE ... WHERE` allowed with DELETE-only grant (no SELECT on referenced columns)

Differential (`matrix2.out`, `mut:del:6` / `del m6`): role `del` with only
`GRANT DELETE ON t` can run `DELETE FROM t WHERE a = 1` (ES `DELETE 1`);
PostgreSQL denies `42501` because `a` is read in the predicate and requires
SELECT on it. `DELETE FROM t` without WHERE is allowed by both. This gives a
DELETE-only role a predicate/row oracle and violates PostgreSQL's privilege
separation. (For UPDATE with WHERE, both engines denied the UPDATE-only case
in the matrix.)

### R4-8 (LOW, sentinel collision) - Role named `__esuyo_public__` aliases PUBLIC grantee

`PUBLIC_GRANTEE = "__esuyo_public__"` (`src/sql/roles.rs:49-51`) is a normal
role name accepted by `valid_role_name`. `GRANT SELECT ON sentinel_t TO
"__esuyo_public__"` created a PUBLIC grant: unrelated role `zz_user` (no
grant) could `SELECT` the rows, and `REVOKE ... FROM PUBLIC` removed it
(`attack_roles4.py`, `results/attack_roles4.json` `sentinel`). The source
comment says this collision is "accepted and documented", but no mention was
found in `docs/` by grep; granting to the quoted role silently exposes data to
all roles. Role names `public` and `pg_monitor` are also accepted by ES while
PG reserves them; no built-in-role semantics exist in ES, and a quoted role
`"public"` was tested to be distinct from the `PUBLIC` pseudo-role (unquoted
`GRANT ... TO PUBLIC`), so that is compatibility/confusion rather than a
tested bypass.

### Parity note (not a security defect) - Role-name grammar is stricter than PostgreSQL

`attack_roles4.py` compares 17 role-name forms on PG18 and ES:
ES accepts only 7 (ASCII alnum/`_`/`$`/`-`, not leading digit, <=63 bytes);
PG accepts 14 including spaces, quotes, semicolons, Unicode, newlines,
parentheses, leading digits, and truncates 64-byte names to 63. Every
injection payload (`x; DROP TABLE ...`, quotes, newline, backslash) was
rejected by ES with `42601` and the target table remained intact; PG accepted
the quoted names literally and also left the table intact. Quoted/unquoted
case folding matched PG for `"CaseR"` vs `caser`/`CaseR`.

## Verified correct / no defect found at runtime

* **Server-side COPY file access and privilege (24/24 expected outcomes).**
  With `--copy-dir`: `COPY public_t TO` / `COPY (SELECT ...) TO` allowed with
  SELECT; denied without SELECT on the table or secret table/query; `COPY
  FROM` required INSERT; column-list `COPY public_t (a)` honoured column
  grants and `COPY public_t` required table-level grant. Path traversal
  (`../`, `sub/../../`), absolute path outside copy-dir (`/tmp/...`),
  symlinked file and symlinked directory, and hardlink source were all denied
  (`42501`); absolute path inside copy-dir was allowed; `COPY ... FROM
  PROGRAM`/`COPY ... TO PROGRAM` rejected `0A000`. No file escaped the
  copy-dir, symlink target and external file were untouched.
  (`attack_roles4.py`, `results/attack_roles4.json`.)
* **SELECT-variant authorization.** On ES SCRAM 19910, role granted only on
  `sx` was denied (`42501`) for subquery, CTE, `IN (SELECT ...)`, `EXISTS`,
  `UNION ALL`, ordinary `JOIN`, `ASOF JOIN` and `EXPLAIN` against ungranted
  `ux`. `SAMPLE BY 1h` allowed on granted table and denied on ungranted table
  (`sample_by_auth.py`, `results/sample_by.out`).
* **Gateway runtime (same results as round 3).** Through gateway on 19930
  with single Raft backend 19920: `reader` can SELECT granted `gw_t`, denied
  INSERT `42501`, denied `secret_t`; `plain` denied; `writer` can INSERT;
  `SET SESSION AUTHORIZATION esuyo`, `SET ROLE esuyo`, `SET ROLE writer`
  refused `42501` and did not unlock `secret_t`; `DISCARD ALL`, `RESET ROLE`,
  `RESET ALL`, `SET ROLE NONE` did not elevate; pooled-backend prepared
  statement/`DateStyle` did not cross users; alternating reconnect
  `reader`/`plain` preserved restrictions. (`gateway_runtime.py`,
  `results/gwrt.out`, `gateway_runtime.json`.)
* **Backup/restore of roles.** Role `rr` + `GRANT SELECT ON bt` survived
  `admin backup` then `admin restore` to a fresh directory: both `esuyo` and
  `rr` could `SELECT` after restore (`backup_restore_roles.py`,
  `results/backup.out`).
* **Crash durability of `.roles`.** 300 iterations of start server, run
  `CREATE ROLE`/`GRANT`/`REVOKE` on a background thread, `kill -9` after
  0-20 ms: 0 failed startups, `.roles` always existed, mode always `0600`,
  header `ESUYO-ROLES-V1` never malformed, no `.roles.tmp` left, final clean
  start produced no malformed warning and base role/table survived
  (`crash_roles.py`, `results/crash.out`).
* **Raft failover.** 3-node cluster: leader 1 enforced `r_ok` SELECT,
  denied `r_no`/`r_rev`; `SIGKILL` leader 1; new leader 2 preserved all three
  decisions; fresh `GRANT`/`REVOKE` worked on the new leader
  (`raft_role_failover.py`, `results/raft.out`).
* **Round-3 regression re-checks.** `subscribe_revoke.py`: live-feed leak
  after REVOKE is gone (`leaked-after-revoke: False`, no-select start denied
  42501, direct SELECT after revoke denied 42501 in the clean rerun;
  `results/sub.out`). `password_parity.py` rerun: all 14 cases OK
  (empty/NULL/long password, NFC/NFD, expired/future VALID UNTIL, NOLOGIN,
  CONNECTION LIMIT, unknown/wrong user timing parity) (`results/pw2.out`).
* **Dependency (`stringprep`).** `Cargo.lock` resolves `stringprep 0.1.5`
  (checksum `7b4df3d...`), license `MIT/Apache-2.0`, author Steven Fackler,
  repository `https://github.com/sfackler/rust-stringprep`, dependencies
  `unicode-bidi`, `unicode-normalization`, `unicode-properties` (all already
  present in the lockfile). No new transitive crate names were added by the
  crate itself; `stringprep` is also used by sqlparser/postgres-types in the
  same lockfile.

## Differential matrix summary (`matrix_roles4.py`, `matrix2.out`)

1159 generated probes across 18 actors x read/mutation/COPY/column/membership/
DDL cases: `OK 1060, DATA 44, SECURITY 9, AVAIL 45, MSG 1`. The 9 SECURITY
entries map to R4-2 (column combo `SELECT b`, `GROUP BY b`, `col1`), R4-6
(view `SELECT *` for five actors), and R4-7 (`del m6`). The 44 DATA entries
are mostly representation/content differences (EXPLAIN text, DISTINCT/GROUP
output formatting, catalog content) and were not treated as authorization
bypasses; 45 AVAIL entries are unsupported features/forms (e.g. `REASSIGN
OWNED`, `DROP OWNED`, temp tables, `CREATE FUNCTION`, `PREPARE`, cursors).
The 1 MSG and 7 MSG in `diff2.out` are message-text differences. `diff2.out`
summary: `OK 90, AVAIL 6, MSG 7, DATA 2, WORLDFAIL 4, SECURITY 1`; the
SECURITY entry is R4-5 (`set_role_superuser_authid` after `RESET ROLE`).

## Gates on unpatched HEAD (gate-src, no workaround)

* `cargo fmt --check`: **PASS** (exit 0).
* `cargo clippy --all-features --all-targets -- -D warnings`: **FAIL**
  (exit 101, two E0004 at `src/sql/roles.rs:5308,5895`; no lint assessment
  possible).
* `cargo test --all-features --no-fail-fast`: **FAIL** (exit 101, same two
  E0004 compile errors; no tests run).
Logs: `results/fmt.out`, `results/clippy.out`, `results/test-unpatched.out`.

## Performance (single A/B pair; noisy shared laptop)

Harness: `perf_roles4.py` on `agent@192.168.5.56` under `~/bench/run/quiet`
(slot locks), old baseline `~/bench/review-int14/esuyo-server` vs this
branch's release binary (built from the server patched copy; `esuyo-server`
is a static-logic-equivalent release binary copied to the laptop).
Each run: fresh trust server on 127.0.0.1:19946, 5,000,000-row
`(LONG,SYMBOL,DOUBLE)` table loaded by COPY, aggregate
`count/sum/avg/min/max` (median of 5 after 2 warmups), point SELECT
`WHERE a = 2500000` (median of 9 after 2 warmups), 100,000 pipelined
single-row INSERTs, then point SELECT on 100k-row inserted table.
The old binary rejects `CREATE ROLE ... LOGIN` (no role catalog), so role
metrics exist only for the new binary; role overhead below is new
role vs new superuser on the same run.

One complete A/B pair (`perf_oldD.json`, `perf_newD.json`) finished; a second
pair was queued behind other jobs sharing the laptop's slot locks and was
cancelled by the review time limit / slot contention (load average ~5.8 during
the completed pair). Results in ms (median; best in parentheses):

| metric | old int14 | new roles4 | old→new / role vs super |
|---|---|---|---|
| COPY load 5M rows | 2711.7 | 2747.0 | +1.3% |
| aggregate, superuser | 8.686 (8.372) | 9.445 (8.638) | +8.7% (+3.2% best) |
| point SELECT, superuser | 12.561 (11.674) | 12.060 (11.153) | -4.0% |
| 100k single-row INSERTs | 35.486 s (2818/s) | 35.624 s (2807/s) | +0.4% |
| aggregate, granted role | n/a | 9.736 (8.474) | +3.1% vs new super |
| point SELECT, granted role | n/a | 15.753 (13.941) | **+30.6%** vs new super |
| point SELECT on 100k ins_t, superuser | 0.501 (0.305) | 0.427 (0.257) | -14.7% |
| point SELECT on 100k ins_t, role | n/a | 0.352 (0.317) | -17.6% vs new super |

**Budget assessment: not certifiable from this single noisy pair.**
* Superuser aggregate is +8.7% nominally above the <2% budget, but within-run
  samples span 8.37-9.65 ms (old) vs 8.64-10.41 ms (new) on a load-5.8
  machine; point SELECT is -4% and inserts +0.4%, so this looks like noise /
  single-pair variance and needs repeated quiet A/B/A/B runs before a
  pass/fail. It cannot be signed off as <2%.
* Role aggregate is +3.1% (within the <5% role budget) and inserted-table
  point SELECT role is not slower, but `perf_t` point SELECT as the granted
  role is consistently ~2.8-3.4 ms slower than superuser across all 9 samples
  (no overlap between old/new superuser best and role quartiles), nominally
  +30.6% median and +25% best. This may be a real per-query role check on the
  non-aggregate streaming SELECT path; it requires a focused repeated run to
  confirm, and means the <5% role budget is not established for point SELECT.
* A second A/B pair was attempted (`run_perf_roles4.sh`) but lost to shared
  desktop slot contention; no numbers from it were used.

## Limitations

* Runtime results necessarily used the two-match-arm-patched server copy
  because unpatched HEAD does not build; the patch only adds exhaustive match
  arms and does not alter role/privilege semantics. Worktree source/tests
  remain untouched.
* `matrix2.out` DATA/AVAIL noise was triaged by category, not line-by-line;
  no new security bypass was found among the inspected DATA entries.
* COPY tests cover operator-configured `--copy-dir`; `COPY TO ... WITH
  (OVERWRITE)` over an existing symlink, concurrent filesystem races, and
  Windows behavior were not tested. Crash testing was `kill -9` (page cache
  survives), not power-loss/fsync fault injection. Raft testing was a single
  leader kill, not partitions/rolling upgrades or replica read windows.
* Gateway testing used one backend; gateway failover/multiple replicas and
  client password auth modes (SCRAM/MD5/cleartext) were not rerun (round 3
  covered cleartext/identity pooling).
* No TLS/channel binding or MD5 wire parity; no `SAMPLE BY`/`ASOF` with
  unauthorized table combinations beyond those listed; no long-duration soak
  or >60-connection concurrency; no fuzzing of the `roles.rs` lexer/parser.
* Time limit: runtime probes, gates, perf and cleanup were completed in the
  available review window; anything not listed here was not exercised.

## Repro index

Scripts in `scripts/review_roles4/` (run on the server harness dir with
`PYTHONPATH=$HOME/bench/pyclient` unless noted):
* `matrix_roles4.py` -> `results/matrix2.out` (1159 differential probes).
* `diff_roles4.py` -> `results/diff2.out` (roles2 matrix extension incl. R4-5).
* `superuser_inherit.py` -> `results/suinh.out`,
  `results/superuser_inherit.json` (R4-5 direct vs SET ROLE vs RESET).
* `prepared_gap.py`, `asyncpg_gap.py`, `JdbcGap.java` ->
  `results/prep.out`, `results/prepared_gap.json`,
  `results/prepared_auto.json`, `results/asy2.out`, `results/jdbc.out` (R4-4).
* `race_roles.py` -> `results/race.out`, `results/race_roles.json` (R4-3).
* `attack_roles4.py` -> `results/attack2.out`,
  `results/attack_roles4.json` (role names, injection, COPY, R4-7, R4-8).
* `sample_by_auth.py` -> `results/sample_by.out` (SAMPLE BY/ASOF auth).
* `crash_roles.py` -> `results/crash.out` (300 kill -9 iterations).
* `raft_role_failover.py` -> `results/raft.out` (3-node leader failover).
* `backup_restore_roles.py` -> `results/backup.out` (role backup/restore).
* `gateway_runtime.py`, `gw_setup.py` -> `results/gwrt.out`,
  `results/gateway_runtime.json`.
* `subscribe_revoke.py`, `password_parity.py` -> `results/sub.out`,
  `results/pw2.out` (round-3 regression re-checks).
* `perf_roles4.py`, `perf_summary.py`, `run_perf_roles4.sh` ->
  `results/perf_oldD.json`, `results/perf_newD.json`,
  `results/perf_summary.txt` (single A/B pair, see Performance section).
* `revoke_check.py` -> `results/revoke_check.out` (standalone REVOKE sanity
  on the restarted SCRAM server).
* `util.py`, `gw_state_values.py` - shared helpers/extra probes.

## Cleanup state

* **Server (`miguel@192.168.5.40`)**: all review-owned processes stopped
  (`esuyo-server` SCRAM 19910, trust 19911, Raft backend 19920, gateway
  19930, and the private PostgreSQL 18 oracle 19900 via
  `pg_ctl -D ~/bench/wt-review-roles4-srv/pgdata stop -m fast`).
  Verified afterwards: no listeners on 19900-19949 and no
  `wt-review-roles4-srv` processes. Harness outputs and copied source/data
  directories remain under `~/bench/wt-review-roles4-srv`; the build trees
  (`~/bench/wt-review-roles4-srv/target`, `gate-target`) were **not deleted**
  because file-deletion commands are blocked by the agent tool policy in this
  environment. Operator follow-up: remove those two target directories to
  recover space; no review processes remain attached to them.
* **Laptop (`agent@192.168.5.56`)**: every `perf_roles4.py` run stops its own
  server; the second queued pair was cancelled (shell timeout / slot
  contention) and verified no `perf_roles4`/`wt-review-roles4` process was
  left running. Artifacts left under `~/bench/wt-review-roles4-perf/`,
  `~/bench/wt-review-roles4-new-server`, `~/bench/perf_roles4.py`,
  `~/bench/run_perf_roles4.sh`.
* **Worktree**: no product source or product test file was modified. Added
  only `docs/review-roles4.md`, `scripts/review_roles4/*` and archived
  harness results under `scripts/review_roles4/results/`.
