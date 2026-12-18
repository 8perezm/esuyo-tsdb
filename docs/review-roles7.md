# Independent security review — round 7 (`review/roles7` = `fix/roles7` + current main)

Reviewer: independent security review (Hy4). Date: 2026-12-17.
Started `date -u` 09:19:42 UTC. Target HEAD `7b44e15` (merge of
`a0f1788` into `fix/roles7`). No product source was edited by this review;
only `docs/review-roles7.md` and `scripts/review_roles8/**`.

Runtime: server `miguel@192.168.5.40:~/bench/wt-review-roles7-srv`
(release build of the exact worktree, `CARGO_TARGET_DIR=.../target`,
PG 18.7 oracle under `~/bench/tools/pgserver`), loopback ports 22010–22020.
Harnesses and raw JSON: `scripts/review_roles8/`. Every server/test was
started under `timeout`; all were stopped at the end (see Cleanup).

## Verdict: **NO-GO**

A single decisive finding (R8-1) is a complete privilege escalation from a
`CREATEROLE` role to the bootstrap superuser, reachable both on the direct
PostgreSQL port and (with a write grant to pass the gateway's read-only
filter) through the gateway. PostgreSQL 18.7 refuses the same statement with
`42501`. The round-6 fixes that were re-read adversarially (column-alias
`physical_name`, `ARRAY(SELECT)` gate, `pg_stat_statements`, `ALTER ROLE SET`,
optimistic-install rollback) all held in the probes below except one narrow
`ARRAY(SELECT)` wrapper (R8-2, no data disclosed). The merge hand-resolution
in `src/gateway/session.rs` held on every login failure path probed.

## Findings

### R8-1 (CRITICAL — privilege escalation + gateway lockout) — `CREATEROLE` may alter/rename/drop the virtual bootstrap superuser

**Root cause.** `Engine::can_admin_role` (`src/sql/roles.rs:3675-3686`) decides
whether a non-superuser with `CREATEROLE` may administer a target by looking
up `ident.catalog.roles.get(target)` and treating a missing catalog row as
administerable (`is_none_or(|t| !t.superuser)`). But the bootstrap superuser
(`--user esuyo`) is a *virtual* role: `role_def_in` (`roles.rs:2268-2279`)
synthesises `superuser=true` for it when it has no catalog row, and
`all_role_defs` shows it in `pg_roles`. Therefore a `CREATEROLE` role is
allowed to `ALTER ROLE esuyo …`, `ALTER ROLE esuyo RENAME TO …` and
`DROP ROLE esuyo`, even though it cannot set the SUPERUSER attribute or create
a superuser (those two checks did fire correctly).

**Impact (direct PG port, fresh standalone server on 22013, clean data dir):**
1. `CREATE ROLE cr LOGIN CREATEROLE PASSWORD 'Role7!Passw0rd1'` (superuser).
2. As `cr`: `ALTER ROLE esuyo PASSWORD 'Hack3d!Passw0rd'` → **`ok`**
   (`PG` oracle: `42501 permission denied to alter role`).
3. `ensure_real_role` now materialises `esuyo` as a catalog row with
   `superuser=true` and the attacker's verifier; `catalog_role("esuyo")`
   then takes precedence over the configured `--password-file` password.
4. Login as `esuyo` / `Hack3d!Passw0rd` → **connected**;
   `SELECT count(*) FROM pg_authid` → **ok (9)**;
   `CREATE ROLE pwned …` → **ok**. Original `bootpw` no longer works.

Evidence: `probe8_escalate.py` / `probe8_escalate.json`
(`ES_createrole_alter_bootstrap_pw=ok`, `PG_cr_alter_superuser_pw=42501`,
`ES_plain_alter_bootstrap_pw=42501`,
`ES_login_esuyo_hacked_pw=ok`, `ES_hacked_superuser_reads_pg_authid=ok`,
`ES_hacked_superuser_creates_role=ok`);
first seen in `probe8_auth.py` / `probe8_auth.json`.

**Same root cause, other statements:** on fresh server 22020 a `CREATEROLE`
role also got `ok` for `ALTER ROLE esuyo RENAME TO esuyo_hacked`,
`DROP ROLE IF EXISTS esuyo` and `ALTER ROLE esuyo SET statement_timeout='1s'`
(`probe8_bootstrap_ddl.json`).

**Gateway path (leader 22014 / gateway 22016, fresh roles):** a `CREATEROLE`
role with any write grant (to clear the gateway read-only filter — a role
with no write anywhere is correctly refused) issued
`ALTER ROLE esuyo PASSWORD 'GwHack3d!Passw0rd'` **through the gateway** and
got `ok` (`probe8_gw_escalate.json`). Consequence: the gateway's own backend
credential (`esuyo`/`bootpw`) no longer authenticates against the leader, so
*all* gateway logins break — `esuyo`/`bootpw` → `ConnectionFailure connection
to backend lost during batch execution`, `esuyo`/new-password → `28P01`,
`gwcr`/its password → `28P01` (`gw_post.py`). This is a remotely triggerable
cluster-wide gateway lockout by a role that is not a superuser.

**Fix direction (not applied — product source is out of scope):** derive the
target's superuser flag from `role_def_in(cat, target)` (or explicitly refuse
the bootstrap virtual name) in `can_admin_role`, and apply the same guard to
`ALTER ROLE … RENAME TO`, `DROP ROLE` and `ALTER ROLE … SET/RESET`.
Add a regression test mirroring the `PG_cr_alter_superuser_pw` differential.

### R8-2 (LOW, no data disclosed) — `ARRAY(SELECT …)` over a CTE alias still skips the privilege collector

`SELECT ARRAY(SELECT b FROM t8)` and `… FROM (SELECT a,b,c FROM t8) q` are
refused (`42501`/`0A000`) as the R6-2 fix intends, but
`WITH q AS (SELECT b FROM t8) SELECT ARRAY(SELECT b FROM q)` returns `ok`
with a single `NULL` for `col8`, who has `SELECT(a)` only. PG 18.7 returns
`42501`. Cause: the `catalog_only` gate in `pg_compat.rs:4232-4240` calls
`extract_from_tables` on the subquery text, sees only the CTE name `q`, and
treats it as a non-table (like a catalog stub), so it erases the subquery
before `priv_collect` can attribute `b`. Same class as the original R6-2;
the result is still NULL (no hidden value observed), so this is a collector
coverage bypass, not a demonstrated disclosure — but if ARRAY subquery
materialisation is ever added it becomes R6-1. Evidence:
`probe8_sql.json`, `colshapes/array_subq_cte`.

### R8-3 (LOW / availability divergence) — gateway refuses `COPY … TO STDOUT` for read-only roles

A role with only SELECT on a table (`ro8`) is refused
`COPY ro_t TO STDOUT` and `COPY (SELECT * FROM ro_t) TO STDOUT` with
`42501 permission denied: role "ro8" is read-only at the gateway`; PG allows
a read-only role to COPY OUT. This is over-restriction, not a bypass — every
write shape tried (INSERT/UPDATE/DELETE/TRUNCATE/COPY FROM/DDL/BACKUP/
VACUUM/CTAS/data-modifying CTE/`nextval`/`setval`/`SET ROLE`/`SET SESSION
AUTHORIZATION`) was refused. Evidence: `probe8_ro.json`.

## Round-6 fixes and merge paths re-read and attacked (held unless noted)

* **Column-alias rename (R6-1).** Read `CombinedColumn.physical_name`,
  `apply_column_aliases` vs `apply_relation_column_aliases` (plan.rs:7987,
  8005), and `priv_attribute_select` / `priv_source_output` /
  `priv_attribute_against` (roles.rs:6123, 6201, 6294). Differential probes over
  table aliases, view aliases, CTE column lists, derived-table column lists and
  a view declared with `v8l(x,y,z)` all denied hidden-column reads exactly as
  PG (`probe8_sql.json`, `colshapes/*`: 24 shapes, only the CTE-ARRAY wrapper
  above diverged). The fix holds for these shapes.
* **`pg_stat_statements` (R6-3).** Denied `42501` for a non-superuser in
  direct, schema-qualified, alias, CTE, `count(*)` and COPY-style forms; both
  `check_query_select` and `check_sql_tables_select` gates fire
  (`probe8_sql.json`, `internal/pg_stat_statements*`). `pg_authid`/
  `pg_shadow` likewise superuser-only; `pg_roles.rolpassword` masked.
  `pg_stat_activity` is *more* restrictive than PG (only the caller's row,
  empty query text vs PG's `<insufficient privilege>`), not a leak.
* **`ALTER ROLE … SET/RESET` (R6-4).** A plain role is refused
  `42501` for `ALTER ROLE other SET`; self/superuser forms still ack
  (`tests/roles.rs` targeted pass). No early ack before the admin check.
* **`esuyo_role_verifier` channel.** Direct superuser-only `42501`; CTE,
  derived-table, parenthesised, uppercase, schema-qualified and
  parameterised (`$1`) wrappers all error `0A000`/`42501` and never return
  verifier material (`probe8_sql.json`, `internal/verifier*`). A superuser
  creating a view over it gets `0A000` at DDL. No bypass found.
* **Gateway login failure equivalence.** Raw SCRAM wire probe against 22016
  for unknown role, NOLOGIN, passwordless, wrong password and SCRAM-name
  mismatch: every path sent a 16-byte salt, `i=4096`, and the identical
  `28P01` error template `password authentication failed for user "<startup
  user>"` in ~2–5 ms; no `28000`, no early return, no observable timing class
  difference (`gw_wire.py`, `gw_wire.json`, `gw_errcmp.py`). Trust-mode
  unknown-role `28000` remains the documented no-password exception.
  After 5 failures the throttle engaged (delays >5 s) — expected.
* **Password policy.** 11 chars, no digit, no symbol, whitespace-only were
  refused with `22023`; 12 chars, Unicode letters + digit + symbol, very long
  and `PASSWORD NULL` accepted; a role may change its own password with a
  policy-compliant value. Supplied `SCRAM-SHA-256$…` verifiers are accepted
  (`probe8_auth.json`, `policy/*`; my first "malformed" result was a typo in
  the probe's colon placement, corrected in the iteration cases). Crafted
  iteration counts 0, 1, 2³²−1 and 2⁶⁴−1 and a 64 KiB salt were accepted at
  DDL; login attempts failed immediately client-side with `malformed…`/
  `FATAL` under a 5 s alarm — **no server-side hang or crash observed**.
  `verify_cleartext` caps iterations at 10,000,000 and pgwire's Verifier mode
  does no server-side PBKDF2. Not a DoS in this build.
* **Read-only gateway flag** (R8-3 exception aside) held for all tested
  write shapes. `SET ROLE esuyo`, `SET SESSION AUTHORIZATION esuyo` were
  `42501`; `copy_to_table/query` were the only divergences.

## Gates

See final gate log `scripts/review_roles8/gates8.out` (copied verbatim from the
server's `~/bench/wt-review-roles7-srv/gates8.out`). Every gate returned
**RC=0**:

| Gate | Result |
|---|---|
| `cargo fmt --check` | RC=0 |
| `cargo clippy --all-features --all-targets -- -D warnings` | RC=0 |
| targeted `roles/auth_hardening/pg_protocol/memlimit/set_validation` pass 1 | RC=0 |
| targeted pass 2 | RC=0 |
| targeted pass 3 | RC=0 |
| full `cargo test --all-features --no-fail-fast` (suite slot 1) | RC=0 |

Targeted pass counts, identical in all three passes: `auth_hardening` 4,
`memlimit` 13, `pg_protocol` 39, `roles` 53, `set_validation` 2 — all passed.
The full suite logged **209** `test result: ok` lines and **0** failed test
result lines. Test executables were deleted after every run via the same
`gates8.sh`; the full run held suite slot 1 and released it on completion
(`full RC=0 slot=1`, `GATES_DONE`). All runs used `CARGO_BUILD_JOBS=6` /
`RUST_TEST_THREADS=6`.

## What was NOT done / limitations

* No product source was modified; the fix in R8-1 is only a direction.
* Speed vs `main` was not independently reproduced: no usable `main` source
  tree or binary was available on either machine (the author's tarballs are
  gone; `git archive`/`git clone` are permission-blocked in this worker).
  The author's `timing7.json` numbers were **not** trusted or reused as a
  deciding gate.
* The 100-round DDL/login race, 300× `kill -9`, Raft leader-kill/snapshot,
  mixed old/new `.roles` format and the ENOSPC/read-only `.roles` injection
  were not reproduced this round. An EISDIR injection at
  `<dd>/.roles.tmp` did **not** reach the persist path — in standalone mode
  `.roles` is written on WAL replay at restart, not at CREATE ROLE time —
  so the round-6 rollback fix remains untested by me (the author's probes
  are on record; I make no new claim).
* SASLprep with real psql/JDBC/asyncpg/tokio-postgres clients was not run;
  only the in-repo unit parity and ASCII wire behaviour were exercised.
* Crafted-verifier DoS probes used a 5 s client alarm and SCRAM (psycopg);
  a long-lived, high-rate SCRAM login storm against a crafted verifier was
  not run.
* PG oracle has no `pg_stat_statements` extension, so that differential is
  ES-side fact + PG `42P01`, as in round 6.
* The PG-oracle `pg_hba.conf` is trust-first (author's note); password-auth
  parity rests on the in-repo SCRAM tests and ES-side wire probes.

## Cleanup

All processes and artifacts owned by this review were removed after the final
gate passed:

* Stopped the PG 18.7 oracle (22010) with `pg_ctl -m fast stop`, and killed the
  ES standalone servers (22011 scram, 22012 trust), the Raft leader/repl
  (22014/22015) and the gateway (22016) together with their `timeout`
  wrappers. A final `ss -ltnp` check showed **no listeners** on 22010–22020.
* Deleted the server build target `~/bench/wt-review-roles7-srv/target`
  (2.5 G) and the run/data directory `~/bench/wt-review-roles7-srv/run8`
  (424 M). No log file over 100 MB existed. The harnesses, raw JSON/`.out`
  results and `gates8.out` were kept on the server and in
  `scripts/review_roles8/` as review evidence.
* Deleted the laptop temp copy `~/bench/wt-review-roles7-lap` (56 M); no
  `/dev/shm/*roles7*` dirs, tarballs or owned processes remained on the laptop.
* Final server disk free: 77 G (well above the 20 G floor); load average ~3.7.

No git state was mutated and nothing was committed; the leader owns the commit.
