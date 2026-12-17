# Independent security re-review — roles/privileges (`feat/roles`, round 2)

Reviewer: independent adversarial reviewer (low-privilege login role; separately
unauthenticated network peer). Date: 2026-12-15. Target: `feat/roles` + main
merge + the fix round, built from this worktree on `miguel@192.168.5.40`.
**Product source was not modified.**

Method: differential testing against a real PostgreSQL 18.7 oracle (user-space
install under `~/bench/tools/pgserver`, port 19900, trust auth, superuser
`miguel`) and a fresh esuyo-server from this worktree (port 19901, `--auth
scram`, bootstrap `esuyo`/`bootpw`). Harness: `scripts/review_roles2/`
(`diff_roles2.py` privilege/DML/DDL battery, `auth_crash.py` authentication +
kill-9 durability, `drop_owner.py` ownership probe), psycopg 3 from
`~/bench/pyclient`. Each differential case builds its own uniquely-suffixed
world in both engines, then compares allowed/denied, SQLSTATE class and returned
rows. Allocated ports 19900-19913, loopback only, every process time-bounded.

Invariant used: **esuyo allows while PG denies = security finding**; esuyo
denies while PG allows = availability/compat.

## Re-test of the first review's items

| ID | First-review claim | Round-2 result |
|----|--------------------|----------------|
| S1 | COPY(query)/file/SUBSCRIBE no privilege check | **FIXED** for `COPY (query) TO STDOUT` and `COPY t TO STDOUT`: a role with no grant now gets `42501` in both engines (`copy_query_leak`). `COPY … TO '<file>'` and `COPY (query) WITH (SUBSCRIBE)` were not re-run live (source now calls `check_plan_privileges_for_session` at the copy-out and subscription sites). |
| S2 | REVOKE CASCADE does not cascade | **FIXED**: after `GRANT … WITH GRANT OPTION` → downstream grant → `REVOKE … CASCADE`, the downstream grantee is denied in both (`revoke_cascade`). |
| S3 | REVOKE RESTRICT ignored | **FIXED**: `REVOKE … RESTRICT` with a dependent grant is refused in both with the same SQLSTATE class (`revoke_cascade`). |
| S4 | membership REVOKE CASCADE parse error | **FIXED**: `REVOKE role FROM member CASCADE` parses and cascade-removes downstream membership in both; `REVOKE ADMIN OPTION FOR … CASCADE` also matches (`membership_cascade`). |
| S5 | pg_authid readable by non-superusers | **FIXED** for `pg_authid` (`42501` in both). Residual class issue on `pg_shadow` (N6). |
| A1 | NOINHERIT member cannot SET ROLE | **FIXED**: `SET ROLE` succeeds for a NOINHERIT member in both, including to a superuser role (`set_role_identity`). |
| A2 | SET SESSION AUTHORIZATION self refused | **FIXED**: self succeeds, setting another role is denied, in both. |
| A6 | standalone sequence name resolution | **FIXED**: `nextval`/`currval` on `CREATE SEQUENCE s` now resolve and honour USAGE/SELECT grants exactly like PG (`sequences`). |
| M1/M2 | membership cycle / SET ROLE ghost error class | No divergence observed in round 2: cycle grants are refused by both; `SET ROLE ghost` is refused by both. |
| M3 | connection-limit refusal lacks 53300 | **NOT FIXED** (N9): the message is still `sorry, too many clients already` with no SQLSTATE. |
| A3/A4 | views invoker-rights, VACUUM owner | Still present and still documented as deviations (`misc_ddl`, `copy_view`); no leak added. |

## New findings

### N1 (MED) `ALTER TABLE … OWNER TO` does not require membership in the new owner

Repro (`diff_roles2.py::ownership`): `own_r` owns `t`, then as `own_r`:
`ALTER TABLE t OWNER TO other_r` where `own_r` is not a member of `other_r`.

| | PG 18 | esuyo |
|---|---|---|
| `ALTER TABLE t OWNER TO other_r` | `42501 must be able to SET ROLE "other_r"` | **succeeds** |

An object owner can bequeath ownership to any role, including roles it cannot
act as. PostgreSQL's membership rule exists to keep ownership from being pushed
onto (or pulled from) unrelated identities; here an owner can, for example,
hand a table to a role that will later be re-created under the same name.
(Relatedly: `DROP ROLE` of a role that still owns objects is correctly refused
with `2BP01`; verified separately once the ownership transfer was removed from
the equation.)

### N2 (MED) forged grantor accepted: `GRANT … GRANTED BY <other role>`

Repro (`diff_roles2.py::granted_by`, `granted_by_revoke_chain`):
`mem_r` holds `SELECT … WITH GRANT OPTION` on `t` (owned by `own_r`), then

```sql
GRANT SELECT ON t TO leaf_r GRANTED BY own_r;
```

| | PG 18 | esuyo |
|---|---|---|
| statement | `0A000 grantor must be current user` | **succeeds, grantor recorded** |
| `leaf_r` can then read `t` | n/a (grant refused) | **yes** |

The fix round made grantor records authoritative for REVOKE dependency
walking, so accepting an arbitrary `GRANTED BY` lets a grant-option holder
create a grant attributed to someone else. In this run a later
`REVOKE … FROM mem_r CASCADE` still removed leaf's access, but the forged
grantor is the kind of inconsistency that can make a targeted revocation miss
a grant (or remove an unrelated one). `GRANTED BY mem_r` (the truthful case)
is accepted by both.

### N3 (MED) any user table whose name starts with `pg_` is exempt from privilege checks

Repro (`diff_roles2.py::pg_prefix_table`): `own_r` creates
`CREATE TABLE pg_userdata_X (a, b, c)` with a row; `plain_r` has no grant:

| | PG 18 | esuyo |
|---|---|---|
| `SELECT * FROM pg_userdata_X` as `plain_r` | `42501 permission denied for table` | **returns the row** |

Root cause (source review): `Engine::is_system_table` (`src/sql/roles.rs`)
treats **any** name starting with `pg_` as a system catalog, and
`check_query_select` skips the privilege check for it. System catalogs should
be matched against an exact list (the code already has `SYSTEM_TABLES` and
`pg_compat::is_virtual_name`), not a prefix. Impact: a data table named with a
`pg_` prefix is world-readable; it also lets an attacker create `pg_*` tables
that catalog-reading tools may mistake for system objects (shadowing not
verified). This is the same class of bug as S5, fixed only for the exact
`pg_authid` name.

### N4 (MED) `SELECT … FOR UPDATE` needs only `SELECT`

Repro (`diff_roles2.py::for_update`): `plain_r` has only `SELECT` on `t`:

| | PG 18 | esuyo |
|---|---|---|
| `SELECT * FROM t FOR UPDATE` | `42501 permission denied for table t` (UPDATE required) | **succeeds, rows returned** |

No data is disclosed beyond the SELECT grant, but a role without any write
privilege can take row locks (blocking writers) on rows it may not update.

### N5 (MED) `.roles` is world/group readable (0664) with 0775 parent directories

Observed on a live data directory: `.roles` is `-rw-rw-r--` (0664), its data
directory `drwxrwxr-x` (0775). The file contains SCRAM-SHA-256 verifiers *and*
the MD5 inner hash used for MD5 login (pass-the-hash) — exactly the material
`docs/SECURITY.md` says to treat as secret. PostgreSQL's `pg_authid` is `0600`.
`persist_roles` (`src/sql/roles.rs`) writes a temp file with the default umask
and renames it into place without ever setting a restrictive mode. Any local
user who can read the data directory can authenticate as any role over MD5 or
mount an offline dictionary attack on SCRAM.

### N6 (LOW) `pg_shadow` / `pg_catalog.pg_shadow` still selectable by non-superusers

`plain_r` gets `SELECT 0` (no rows) from `pg_shadow` while PG raises
`42501 permission denied for view pg_shadow`. No verifier is disclosed (same
residual class as S5). `pg_roles.rolpassword` returns NULL where PG masks
`********` (message-level only). `esuyo_role_verifier()` is correctly
superuser-only.

### N7 (LOW) `REVOKE EXECUTE ON FUNCTION` is a parse error

`REVOKE EXECUTE ON FUNCTION f() FROM PUBLIC` → esuyo `42601 parse error:
expected FROM in REVOKE role form` (PG: `REVOKE`). Every esuyo function is
therefore permanently executable by PUBLIC (the default) with no way to
restrict it. Bodies are invoker-rights, so this is not an escalation, but it
blocks a normal hardening step.

### N8 (LOW/AVAIL) column-level `INSERT` grants are not honoured

`GRANT INSERT (a) ON t` then `INSERT INTO t (a) VALUES (1)`: PG allows, esuyo
`42501`. Column grants work for SELECT/UPDATE but not INSERT.
`COPY t(a) TO` with a column SELECT grant matched PG exactly (both allowed),
and `COPY t TO` without a full-table grant was denied by both.

### N9 (LOW) connection-limit refusal has no SQLSTATE 53300 (M3, not fixed)

A role at `CONNECTION LIMIT` gets `sorry, too many clients already` with no
SQLSTATE, while PG reports `53300 too_many_connections`. Enforcement itself
works (second connection refused, allowed after the first closes).

### N10 (INFO) unsupported syntax blocked two attack paths

`CREATE TEMP TABLE` → `0A000 unsupported SQL`, and `PREPARE`/`DECLARE CURSOR` →
denied/unsupported. Consequences: there is no cross-session temp-table
namespace leak to find (probe: other user cannot read/drop it, both engines
deny), but the prepared-statement/cursor-opened-before-REVOKE paths could not
be re-exercised through SQL text. Extended-protocol prepared statements are
covered by the leader's `tests/roles.rs`; I did not re-run them independently.

## Authentication (esuyo, `--auth scram`)

- Correct password: connects. Wrong password, unknown role, `NOLOGIN`,
  expired `VALID UNTIL`, and a role with no password: all fail with the same
  generic `FATAL: Password authentication failed` (28P01) — no existence or
  attribute oracle. This intentionally differs from PG's 28000 texts for
  NOLOGIN/expired, as documented.
- Empty-password cases cannot be tested from libpq clients (`fe_sendauth: no
  password supplied`), so a server-side empty-password bypass is neither
  confirmed nor excluded.
- `CONNECTION LIMIT` enforced (N9 for the message).

## Durability (kill -9) and storage

`persist_roles` is a temp-file + fsync + rename + directory fsync (source), so
torn catalogs should be impossible. Four kill-9 rounds (two during `GRANT
SELECT`, two during `ALTER ROLE … PASSWORD`, delays 0-3 ms) were run on a
separate instance:

- every restart loaded the catalog and served connections;
- `cr` always logged in with its last fully-committed password and never with
  a wrong one;
- the table grant after restart was either fully present or fully absent
  (rounds observed: denied, granted, denied, denied) — never half-applied and
  never granted when it had not been issued.

This is a small sample; a longer soak is still warranted. Note that a
*malformed* `.roles` is failed open to an empty catalog with a warning
(`load_roles`), which removes all role enforcement while leaving the
bootstrap superuser able to log in.

## Not covered in round 2

- **Gateway runtime** (identity forwarding, pooled-backend reuse across users,
  `SET ROLE` leakage in the pool): not exercised. No independent evidence for
  or against the fix round's gateway hardening.
- **Replication/Raft**: catalog replication, failover, snapshot install,
  backup/restore of `.roles` not exercised.
- **Performance** (superuser/role overhead on 5M-row aggregates and 100k
  single-row inserts): not measured.
- `COPY … WITH (SUBSCRIBE)` live feed, `COPY FROM STDIN`, MD5/cleartext/trust
  auth-mode parity, and `COPY … TO '<file>'`.
- Only 4 crash rounds; no `kill -9` exactly between WAL append and `.roles`
  rename.

## Repro index

- `scripts/review_roles2/diff_roles2.py` — full differential battery
  (`--only <case>` to isolate). Last full run: 60 OK, 4 AVAIL, 6 MSG, 5
  SECURITY, 1 DATA, 4 WORLDFAIL (the WORLDFAILs are esuyo-unsupported syntax:
  CREATE TEMP TABLE, a function-body form, REVOKE EXECUTE ON FUNCTION, plus the
  PG-side refusal of the forged GRANTED BY in a world setup).
- `scripts/review_roles2/auth_crash.py` — auth parity + kill-9 rounds.
- `scripts/review_roles2/drop_owner.py` — DROP ROLE with owned objects
  (`2BP01` as expected) / ownership probe.
