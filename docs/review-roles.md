# Adversarial security review — users, roles and privileges (`feat/roles`)

Reviewer: adversarial attacker model (low-privilege login role; separately an
unauthenticated network peer). Date: 2026-12-15. Target: the `feat/roles`
branch in worktree `review-roles`, binary copied from
`~/bench/review-int12/esuyo-server` (main + time zones r3 + notify/locks v1 +
indexes r2 + roles). **Product source was not modified.** Differential oracle:
a private, loopback-only PostgreSQL 18.7 server under
`~/bench/wt-review-roles/pgdata` (port 19800, superuser `miguel`, trust auth);
esuyo under test on port 19810 (`--auth scram`, bootstrap `esuyo`/`bootpw`,
`--log-queries`). Harness: `scripts/review_roles/*.py` (psycopg 3,
`PYTHONPATH=$HOME/bench/pyclient`); raw JSON results in
`scripts/review_roles/results/`. Every run was loopback-only, time-bounded,
and all spawned processes were stopped at the end.

Status: **in progress** (report updated incrementally; findings below are
confirmed on the running binary unless marked "source review").

---

## Summary of confirmed defects

| ID | Severity | Defect | PG (expected) | esuyo (actual) |
|----|----------|--------|---------------|----------------|
| S1 | **HIGH** | `COPY (SELECT …) TO STDOUT` performs **no privilege check** — arbitrary table data disclosed to a role with no `SELECT` grant | `42501 permission denied for table t` | rows returned (`1\tx\t1.5\n`) |
| S2 | HIGH | `REVOKE … CASCADE` (table privileges) does **not cascade** — grants made by a grant-option holder survive the grantor's revocation | downstream grantee denied `42501` | downstream grantee still reads |
| S3 | MED | `REVOKE … RESTRICT` / plain `REVOKE` with dependent grants succeeds and strips the grantor's grant, leaving dependants (PG refuses) | `2BP01 dependent privileges exist` | `REVOKE` succeeds, inconsistent catalog |
| S4 | MED | Role-membership `REVOKE … CASCADE` is a **parse error**; downstream memberships cannot be cascade-revoked | `REVOKE ROLE`, cascades | `42601 parse error: unexpected trailing tokens` |
| S5 | LOW | `pg_authid` readable by any login role (values correctly masked to NULL) | `42501 permission denied for table pg_authid` | `SELECT` succeeds, `rolpassword` all NULL |
| A1 | LOW (avail) | `NOINHERIT` member cannot `SET ROLE` to a granted role | `SET` succeeds | `42501 permission denied to set role` |
| A2 | LOW (avail) | `SET SESSION AUTHORIZATION <self>` refused to non-superuser | `SET` succeeds | `42501 must be superuser` |
| A3 | LOW (avail) | Views use invoker rights (documented): a caller granted only `SELECT ON v` cannot read, and cannot create a view over a table they cannot read | both allowed (PG views are definer-rights) | `42501 permission denied for table t` |
| A4 | LOW (avail) | `VACUUM t` requires table ownership | allowed | `42501 must be owner of table t` |
| A5 | LOW (avail) | `DROP ROLE` terminates live sessions of that role | existing session keeps working | next statement `42501 terminating connection … (role dropped)` |
| A6 | LOW (avail) | `nextval('s')` for a standalone `CREATE SEQUENCE s` fails name resolution | `SELECT 1` (sequence privilege respected) | `42P01 table not found: "sequence \"s\""` |
| M1 | INFO | Membership cycles / self-grant error class differs | `0LP01` | `42601 parse error` |
| M2 | INFO | `SET ROLE` to a nonexistent role error class differs | `22023 invalid_parameter_value` | `42501 insufficient_privilege` |
| M3 | INFO | Connection-limit refusal message lacks `53300` | `53300 too_many_connections` | `ERROR: sorry, too many clients already` |

Non-defects verified correct are listed at the end.

---

## S1 — HIGH: `COPY (query) TO` discloses data without `SELECT`

**Minimal repro** (`scripts/review_roles/copy_leak_repro.py`; world: table
`t(a LONG,b SYMBOL,c DOUBLE)` with two rows owned by `own_r`, role `plain_r`
with **no grant at all**, catalog non-empty):

```
psql -h 127.0.0.1 -p 19810 -U plain_r   # password pw
SELECT a FROM t;                         -- 42501 permission denied for table t
COPY (SELECT a, b, c FROM t) TO STDOUT;  -- returns 1\tx\t1.5\n  (DATA LEAK)
```

Observed on esuyo: `COPY(query): 8 bytes -> b'1\tx\t1.5\n'` while
`plain SELECT: 42501`. On PG 18 the same `COPY (SELECT …)` raises
`42501 permission denied for table t`.

**Affected paths:** simple-protocol `COPY (SELECT …) TO STDOUT` (verified);
by source inspection the same omission exists in `copy_to_file_response`
(`src/pg/mod.rs:5893-5945`, server-side `COPY … TO '<path>'` with `--copy-dir`)
and in `subscription_response` / `start_subscription`
(`src/pg/mod.rs:6229-6246`, `src/sql/subscription.rs` has no privilege check at
all) for `COPY (query) WITH (SUBSCRIBE)` — source-confirmed, not runtime-tested
because it needs a live writer.

**Root cause** (`src/pg/mod.rs`):
- `SessionCmd::CopyOut` (~line 5345) calls `engine.check_copy_privilege(sid,
  &spec.table, false)` **only when `spec.query.is_none()`**. For `COPY (query)`
  the guard is skipped, so the explicit SELECT-probe never runs.
- `copy_out_response` (~lines 6375-6426) and `copy_to_file_response`
  (~5893-5945) call `engine.parse_one` + `plan_statement` on the query but
  **never call `engine.check_plan_privileges(&plan)`**, unlike every normal
  `Engine::execute` statement (`src/sql/mod.rs:2030`). So there is no
  authorization at all on this execution path.
- The streaming fast-path guard `engine.session_may_select(sid, &tables)`
  (~line 4084) protects plain `SELECT`, not the COPY query path.

**Impact:** any authenticated login role can exfiltrate any table, view or
join result it can name, including columns that its column grants do not
cover. This defeats the entire table/column grant model for read access.

**Fix direction:** after planning the COPY query, call
`engine.check_plan_privileges(&plan)` (or equivalently
`session_may_select` + column-aware check) before streaming; do the same in
`copy_to_file_response` and `start_subscription`.

---

## S2 / S3 — HIGH/MED: `REVOKE … CASCADE` does not cascade; RESTRICT ignored

**Minimal repro** (`scripts/review_roles/revoke_cascade.py`):

```sql
-- as bootstrap superuser, with t owned by own_r
GRANT SELECT ON t TO mem_r WITH GRANT OPTION;
-- as mem_r:
GRANT SELECT ON t TO leaf_r;
-- as superuser:
REVOKE SELECT ON t FROM mem_r CASCADE;
-- as leaf_r:
SELECT a FROM t;
```

| statement | PG result for `leaf_r` afterwards | esuyo result |
|---|---|---|
| `REVOKE … FROM mem_r CASCADE` | `42501 permission denied` | **SELECT succeeds** (stale grant) |
| `REVOKE GRANT OPTION FOR … CASCADE` | `42501` | **SELECT succeeds** |
| `REVOKE … FROM mem_r RESTRICT` | revoke itself refused `2BP01 dependent privileges exist`; `leaf_r` keeps access | revoke **succeeds**, `leaf_r` keeps access (mem_r's grant removed — inconsistent catalog) |
| `REVOKE … FROM mem_r` (no CASCADE/RESTRICT) | same as RESTRICT | same inconsistency |

**Root cause** (`src/sql/roles.rs`, `stmt_grant`, ~lines 2696-2856):
`revoke` parses but ignores `CASCADE`/`RESTRICT` (`cur.eat_word("cascade");
cur.eat_word("restrict");` at 2770-2771) and simply clears bits on the
direct target's `table_grants`/`column_grants`. There is no dependency walk:
grants that were made *by* the target (via its grant option) to other grantees
are never removed or invalidated, and RESTRICT's dependency check is absent.
`grantor_may_grant` (2658) also ignores the column list (`let _ = columns`).

**Impact:** an administrator who revokes a compromised grant-option holder
believes access is removed, but downstream grantees retain it indefinitely —
a durable privilege-escalation / failure-to-revoke. The catalog also diverges
from PG on every `REVOKE` with dependants.

**Fix direction:** record the grantor on each grant, and on `REVOKE` either
refuse with `2BP01` (RESTRICT/default) when dependent grants exist, or
recursively remove grants whose grantor loses the privilege (CASCADE).

---

## S4 — MED: role-membership `REVOKE … CASCADE` is a parse error

**Repro** (`scripts/review_roles/membership_cascade.py`):

```sql
GRANT own_r TO mem_r WITH ADMIN OPTION;   -- superuser
GRANT own_r TO leaf_r;                    -- as mem_r
REVOKE own_r FROM mem_r CASCADE;          -- superuser
SELECT a FROM t;                          -- as leaf_r
```

| | PG | esuyo |
|---|---|---|
| `REVOKE own_r FROM mem_r CASCADE` | `REVOKE ROLE`, cascades; `leaf_r` then denied `42501` | `42601 parse error: unexpected trailing tokens in GRANT/REVOKE role form`; `leaf_r` still reads |
| `REVOKE own_r FROM mem_r` (no CASCADE) | `2BP01 dependent privileges exist` | revoke succeeds; `leaf_r` still a member |

**Root cause:** `stmt_grant_membership` (`src/sql/roles.rs:2863-2968`) has no
CASCADE/RESTRICT handling: after parsing it calls `cur.at_end()`, so the
trailing `CASCADE` token produces a parse error. As with S2 it removes only
the direct membership edge, leaving downstream edges.

---

## S5 — LOW: `pg_authid` readable by non-superusers

`SELECT rolname, rolpassword FROM pg_authid` as `plain_r` returns 7 rows in
esuyo, whereas PG 18 denies `42501 permission denied for table pg_authid`.
**No verifier is leaked**: every `rolpassword` is `NULL` for non-superusers
(verified; superuser sees SCRAM verifiers, bootstrap `esuyo` row is NULL).
`pg_roles.rolpassword` is masked the same way; `esuyo_role_verifier()` is
superuser-only (`42501`). This is a message/class deviation, not a disclosure.
Documented intent: `docs/SECURITY.md` says "non-superusers see NULLs and are
refused" — the "and are refused" part does not hold for a direct `pg_authid`
`SELECT`.

---

## Availability / documented-deviation details

- **A1 (NOINHERIT SET ROLE).** `noinh_r` is `NOINHERIT` and a member of
  `own_r`. PG allows `SET ROLE own_r` (NOINHERIT suppresses automatic
  inheritance, not the right to switch). esuyo's `stmt_set_role` calls
  `is_member_of(session_user, target)`, which uses `effective_set` (stops at
  a `NOINHERIT` role) — `42501`. After that, `SELECT a FROM t` is correctly
  denied in both until the role switch succeeds. `src/sql/roles.rs:2542`.
- **A2.** PG allows a non-superuser `SET SESSION AUTHORIZATION` to its *own*
  name; esuyo always requires superuser (`src/sql/roles.rs:2494`).
- **A3 (views).** With only `GRANT SELECT ON v TO plain_r` (view `v` selects
  `a,b` from `t`), PG lets `plain_r` read `v` (definer rights) while esuyo
  denies `42501 permission denied for table t`; plain `SELECT a FROM t` is
  denied in both. Similarly, esuyo refuses `CREATE VIEW … AS SELECT a FROM t`
  to a caller without `SELECT ON t` (PG allows creating the view). This is the
  documented invoker-rights design (`docs/SECURITY.md` "Views/functions are
  invoker-rights by design"), so it is an availability/compat deviation, not
  a leak: verified that obfuscated view definitions
  (`public.t`, `"t"`, aliases, derived tables, scalar subqueries, CTEs,
  `UNION`) all fail to create with `42501` when the caller lacks `SELECT`.
- **A4.** `VACUUM t` requires ownership in esuyo (`LogicalPlan::Vacuum`
  handler, `src/sql/roles.rs:3544`), PG allows a plain role to vacuum.
- **A5.** `DROP ROLE` of a role with a live session kills that session in
  esuyo (`install_role_catalog` marks it terminated, `src/sql/roles.rs:1114`);
  PG lets the existing connection continue. Documented behaviour.
- **A6.** A standalone `CREATE SEQUENCE s` cannot be driven by
  `nextval('s')` in esuyo (`42P01 table not found: "sequence \"s\""`), even
  for the owner/superuser; PG resolves it. esuyo's `nextval` expects the
  serial-column name (`<table>_<column>_seq`) or `sequence_<id>`.

---

## Message-only

- **M1.** `GRANT mem_r TO own_r` (cycle) / `GRANT mem_r TO mem_r`: PG
  `0LP01 invalid_grant_operation`, esuyo `42601 parse error … would create a
  membership cycle`. Both refuse; only class/text differ.
- **M2.** `SET ROLE ghost`: PG `22023`, esuyo `42501` (esuyo checks membership
  before existence — arguably a better non-existence posture).
- **M3.** `CONNECTION LIMIT` refusal: esuyo emits a plain
  `ERROR: sorry, too many clients already` without SQLSTATE `53300`.

---

## Verified correct (no defect)

- **Prepared statements / portals across authorization changes.** A statement
  prepared under one role and re-executed after `REVOKE SELECT` or `SET ROLE`
  to a role lacking `SELECT` is denied in both (PG and esuyo re-check at
  execute: `42501`). `scripts/review_roles/deep.py::sc_prepared_revoke_cross`,
  `leaks.py::sc_prepared_setrole`.
- **Column grants** `SELECT (a,b)` correctly reject `SELECT c`, `SELECT *`,
  CTE/derived/subquery/union/`WHERE c` projections in both.
- **`RETURNING`** requires `SELECT` on returned columns (`INSERT … RETURNING
  *` / `RETURNING a` denied with `42501` when only `INSERT` is held).
- **`INSERT … SELECT`**, joins, subqueries: require SELECT on every source
  (`tests/roles.rs` plus matrix runs).
- **UDF / table-valued function bodies** that read a table the caller cannot
  read are denied (`42501`) in both — invoker rights enforced by plan-level
  check after inlining.
- **`EXPLAIN` / `EXPLAIN ANALYZE`** of an unreadable query is denied without
  executing/revealing (both).
- **Self-escalation refused:** `ALTER ROLE plain_r SUPERUSER`,
  `CREATE ROLE … SUPERUSER` by `CREATEROLE`, `GRANT` by a non-owner,
  `ALTER TABLE t OWNER TO plain_r` by a non-owner — all `42501` in both.
  Last-superuser guard present. `DROP ROLE` of a role owning objects or
  holding grants refused (`2BP01`).
- **Auth gates / equality:** unknown role, `NOLOGIN`, expired `VALID UNTIL`,
  passwordless role, and wrong password all fail with the identical
  `FATAL: Password authentication failed` path; `CONNECTION LIMIT` enforced;
  `--auth trust` still requires an existing LOGIN role. No timing/existence
  oracle observed.
- **Secret hygiene:** no plaintext password (`bootpw`/`pw`) in `<data>/.roles`
  or `--log-queries` output; verifiers are SCRAM-SHA-256 only; query-log
  preview truncates at `PASSWORD`. No existence leak via `esuyo_role_verifier`.
- **Stale grant resurrection:** `DROP TABLE t; CREATE TABLE t;` does **not**
  inherit old grants (`42501` afterwards in both). Table and role `RENAME`
  preserve grants correctly in both.
- **COPY FROM** with only `INSERT` privilege is allowed (correct).

---

## Coverage gaps / not tested (time and environment)

1. **Gateway runtime** — no `esuyo-gateway` binary was present in the copied
   build (`~/bench/review-int12` contains only `esuyo-server`), so gateway
   identity forging, read-only refusal and backend SQL-injection tests were
   **not executed**. Source review: auth-info query escapes single quotes
   (`src/gateway/session.rs:599`), `SET SESSION AUTHORIZATION` from a client
   is classified `Class::Session`, forwarded, and **recorded in
   `session_sets`** (`session.rs:1283-1311`) and replayed onto fresh backends
   *after* the gateway applies the authenticated role
   (`get_backend`, `session.rs:349-380`). Replayed identity-changing SETs are
   re-evaluated by the backend as the authenticated (non-superuser) role and
   refused there, so no escalation was found by inspection — but this needs a
   runtime confirmation with a gateway binary.
2. **Auth-mode differential** — PG oracle ran in `trust`, so SCRAM/MD5/
   cleartext parity (wire-level equality, `28P01`) was only checked on esuyo.
3. **`COPY … WITH (SUBSCRIBE)` live-feed leak** — source-confirmed missing
   check (S1) but not exercised (needs a concurrent writer + short timeout).
4. **Crash/kill-9 during GRANT/CREATE ROLE** (catalog atomicity, torn `.roles`),
   **3-node Raft failover / snapshot install / backup-restore**, **older-binary
   fence**, and **performance** (5M-row aggregate, 100k single-row INSERTs)
   were not run within the time budget. `tests/roles.rs` covers the engine
   level of persistence, WAL kind 33 replication and gateway smoke, but those
   Rust tests were not executed here (no cargo, per the rules).

## Repro index

- `scripts/review_roles/run.py` — privilege matrix (72 OK / 6 AVAIL / 5 SECURITY(raw) / 1 MSG; the raw "SECURITY" rows for `ddl/alter_add` and `ddl/drop_table` were harness artifacts — `LONG` is not a PG type, and PG's view dependency — not defects).
- `scripts/review_roles/deep.py` — prepared statements, views, grant option, cycles, rename, live sessions, COPY FROM, introspection.
- `scripts/review_roles/leaks.py` — COPY(query), obfuscated views, UDF bodies, prepared statement across SET ROLE.
- `scripts/review_roles/revoke_cascade.py`, `membership_cascade.py` — S2/S3/S4 repros.
- `scripts/review_roles/copy_leak_repro.py` — S1 minimal verifiable repro.
- `scripts/review_roles/auth_checks.py`, `stale_grant.py`, `smoke.py`, `util.py`, `setup.sh` — auth/hygiene, stale grants, connectivity, world setup.
