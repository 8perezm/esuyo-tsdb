# Roles round 8 (fix/roles7)

Round 8 fixes the three Hy4 review findings from `docs/review-roles7.md`
(R8-1 CRITICAL, R8-2, R8-3), reruns the round-7 proof set, runs the
reviewer's not-done items (.roles persist-failure injection, 100-round
race, 100x kill-9, Raft .roles, real-client SASLprep, crafted-verifier
storm, speed vs main), and adds one new finding from the persist
injection (R8-4, fixed). Merge/commit is the leader's.

## R8-1 (CRITICAL): CREATEROLE could administer the bootstrap superuser

Reproduced before the fix (release binary, server PG port, adapted
reviewer harnesses in `scripts/roles8repro/`):

- `probe8_escalate`: CREATEROLE `ALTER ROLE esuyo PASSWORD` -> ok;
  login as `esuyo` with the hacked password -> connected; original
  `bootpw` -> rejected. PG oracle: 42501 both actors.
- `probe8_bootstrap_ddl`: CREATEROLE RENAME / DROP / SET on `esuyo`
  -> all ok.
- `probe8_gw_escalate`: same ALTER through the gateway -> ok.

Root cause: `can_admin_role` (`src/sql/roles.rs`) decided
"target is a superuser" with a raw `catalog.roles.get(target)`. The
bootstrap superuser is *virtual* — no catalog row until materialized —
so the check missed it and CREATEROLE passed. Same raw-catalog pattern
in the membership-grant gate (CREATEROLE alone could
`GRANT esuyo TO attacker`) and `CREATE ROLE ... IN ROLE` target
resolution.

Fix: one effective-role-def resolver everywhere a privilege decision
is made about a target role — `role_def_in(cat, name)` (catalog row,
else the synthesized bootstrap superuser):

- `can_admin_role`: target check via `role_def_in`. Covers ALTER ROLE
  (incl. password), RENAME, DROP ROLE, ALTER ROLE SET/RESET. A
  nonexistent target still passes this gate and is refused
  `UndefinedRole` downstream, as before.
- `stmt_grant_membership` (GRANT/REVOKE role membership incl.
  `WITH ADMIN OPTION`): a non-superuser without ADMIN OPTION on the
  target may not grant/revoke membership in an *effective* superuser
  role, CREATEROLE notwithstanding.
- `stmt_create_role` IN ROLE targets: resolved via `role_def_in`;
  non-superusers may not create a role in a superuser role
  (SET ROLE escalation path).

Audit of every missing-row=treat-as-safe site (target `esuyo`
decisions):

| Site | Verdict |
|---|---|
| `can_admin_role` target check | BUG -> fixed (effective def) |
| membership GRANT/REVOKE gate | BUG for superuser targets -> fixed |
| CREATE ROLE IN ROLE resolution | bootstrap was UndefinedRole (safe, wrong error); now explicit superuser gate |
| ALTER self-bypass / superuser-change block | safe once `can_admin_role` fixed (bootstrap session is already superuser) |
| DROP last-superuser guard | uses `all_role_defs_in` — already effective |
| SET ROLE / SET SESSION AUTHORIZATION | membership checks; safe after grant fix. (Pre-fix catalogs that already granted `esuyo` membership keep it — data remediation out of scope.) |
| ALTER ... OWNER TO | membership gate — safe |
| table GRANT/REVOKE (`grantor_may_grant`) | owner/effective-set based — safe |
| DROP OWNED / REASSIGN OWNED | not implemented (parse-refused) — safe |
| `effective_set` under-reports virtual bootstrap | callers patch it (`identity_for_session`, `identity_for_owner`, `role_auth_info_string`); `has_*_privilege(bootstrap)` under-reports — safe direction, compat note only |
| `pg_has_role` bootstrap | handles synth — safe |
| pg wire `catalog_role()` raw get | intended auth-verifier selection (virtual -> configured pw; materialized row -> catalog) — safe after fix |
| `esuyo_role_verifier` | uses `role_def` + superuser-only — held in R7 probe |

Renamed-bootstrap case: a legitimate superuser rename of `esuyo`
leaves `bootstrap_user_name()` still synthesizing a virtual `esuyo`
superuser (pre-existing). Both the renamed materialized superuser and
the resurrected virtual name are now protected by the effective-def
checks (test `r8_createrole_cannot_admin_renamed_bootstrap`).

Tests (`tests/roles.rs`): `r8_createrole_cannot_admin_bootstrap_superuser`
(virtual + materialized bootstrap: ALTER pw / RENAME / SET / DROP /
GRANT / GRANT WITH ADMIN OPTION / CREATE-IN-ROLE / SET ROLE all 42501;
legit CREATEROLE on non-superusers still works),
`r8_createrole_cannot_admin_renamed_bootstrap`.
Post-fix probes: escalate -> ALTER 42501, original pw works;
bootstrap_ddl -> rename/drop/set all 42501, superuser still logs in;
gw_escalate -> ALTER via gateway 42501.

## R8-2: ARRAY(SELECT) over CTE bypassed the privilege collector

Reproduced: `WITH q AS (SELECT b FROM t8) SELECT ARRAY(SELECT b FROM q)`
succeeded (erased to NULL) for a column-unprivileged role; PG: 42501.

Root cause (`src/sql/pg_compat.rs`): the catalog-only degrade gate for
`ARRAY(subquery)` used text-extracted FROM names and treated
"nonexistent as table/view" as safe — a CTE name is nonexistent, so
the subquery was erased to NULL before the planner/collector ever saw
the user table inside the CTE body.

Fix:

- AST gate: the subquery itself must be catalog-only-or-no-FROM
  (`query_is_catalog_only_or_no_from`), recursing through derived
  tables, set operations and the subquery's own CTEs.
- Statement CTE taint set (`tainted_cte_names`): CTEs defined anywhere
  in the statement whose bodies reach a user table — directly,
  transitively through other CTEs, inside nested expression
  subqueries, or by shadowing a virtual catalog name — disqualify the
  degrade. Recursive CTEs (self-reference in FROM) never qualify.
- Text scan retained as defense-in-depth for user tables named only
  inside nested expressions (EXISTS/scalar in WHERE).
- Planner backstop (`src/sql/plan.rs`): a non-degraded `ARRAY(subquery)`
  is planned and run through `check_query_select` before the generic
  Unsupported, so unauthorized callers get PG's 42501 (the collector
  decides) instead of 0A000; authorized callers keep the pre-existing
  Unsupported (ARRAY subquery evaluation does not exist).

Tests: `r8_array_subquery_over_cte_refused_for_unprivileged` — direct,
CTE, nested-CTE, derived-table, virtual-shadow (`pg_class` CTE) and
scalar shapes are 42501 for a column-limited role; LATERAL, recursive
CTE and EXISTS-hidden shapes are refused for a no-privilege role;
catalog degrade (`ARRAY(SELECT relname FROM pg_class)`) still works
for the superuser. Post-fix `probe8_sql`: 44 OK / 1 INFO / 1 SECURITY
(fact) — the only remaining fact row is `session/setauth_self`, which
the review itself classifies as safe (PG permits self
SET SESSION AUTHORIZATION).

## R8-3: gateway refused COPY ... TO STDOUT for read-only roles

Reproduced: `probe8_ro` copy_to_table/copy_to_query -> 42501
"read-only at the gateway" (20 OK otherwise).

Root cause (`src/gateway/classify.rs`): `COPY` unconditionally
classified Write, so the read-only gateway gate refused every COPY.

Fix: `classify_one` special-cases COPY with a quote/comment-aware
top-level (depth-0) direction scan: `TO STDOUT` -> `Class::Read`
(any `FROM`/file/`PROGRAM` form, and the `SUBSCRIBE` streaming form
which also spells TO STDOUT, stay `Class::Write`). The FROM inside
`COPY (SELECT ... FROM t) TO STDOUT` is at depth 1 and not mistaken
for the direction. Backend COPY-out pumping already existed.

Tests: classify unit tests (TO STDOUT table/query/case variants are
Read; FROM/file/PROGRAM and SUBSCRIBE stay Write);
`gateway_role_smoke` now asserts a reader role COPYs TO STDOUT through
the gateway and COPY FROM is refused 42501 at parse; post-fix
`probe8_ro`: 22/22 OK (probe adapted to psycopg3 `Cursor.copy()` —
`execute()` cannot do COPY even against PostgreSQL; a fresh session
is taken after the copy shapes because the psycopg pipeline state
after two COPYs plus the preceding refused writes otherwise desyncs
the *client* — the clean-session COPY TO -> SET sequence was verified
separately against both gateway and leader).

## R8-4 (found by injection): .roles persist failure wedged later DDL

Injecting persist failures (below) showed the first failure surfaced
and rolled back correctly, but every later role DDL also failed with
the stale error: rollback rewinds the catalog version, the next
mutation reuses the failed version number, and
`persist_roles_coalesced` short-circuited on the recorded
`persist_error` for that version without retrying the write.
Fix (`rollback_role_install`): when a rollback actually reverts,
drop the `persist_error` (and any queued `pending`) recorded for the
failed version so the reused version retries the write.
Test: `r8_roles_persist_failure_rolls_back`.

## .roles persist-failure injection

- Engine-level (synchronous persist path, durable test above):
  ENOSPC via `.roles.tmp` -> `/dev/full` symlink, directory in place
  of `.roles`, and read-only data dir each: CREATE ROLE refused,
  catalog rolled back (role absent, login impossible), later good
  DDL succeeds and persists across reopen; only good DDL survives.
- Server/WAL mode note (reviewer's R7 observation confirmed): in
  esuyo-server mode durability is the WAL RoleCatalog record and
  `.roles` is (re)written on WAL replay/restart — a CREATE-time
  injection in standalone server mode does not reach the `.roles`
  write (the WAL record is the commit). The synchronous-persist
  path above is therefore proven at engine level; crash durability
  of the WAL+`.roles` pair is proven by crash7 below.

## Reruns (round-7 proof set, post-fix release binary)

- `attack6`: 93 OK / 1 AVAIL / 0 SECURITY (94) — identical to R7.
- `matrix6`: 3190 OK / 32 AVAIL / 8 SECURITY / 1 INFO (3231) —
  identical counts and classified rows to R7.
- `probe7`: pubtable_none7/pubtable_ins7 SECURITY — same classified
  rows as R7 (probe7.json), no new findings. `probe8`: 5 OK / 5 AVAIL
  / 1 INFO. `probe9`: 4 OK / 4 AVAIL / 2 INFO. `probe10`: comparison
  forms printed. `probe11`: 2 OK / 1 INFO.
- `race6` ROUNDS=100: 100 rounds, 0 errors, 0 missed catalog effects
  (green).
- `crash7` 100x kill-9 during role DDL: kills=100, bad_start=0,
  malformed=0, missing_roles_file=0, base role survived, final
  `.roles` mode 0600, no `.roles.tmp` left.
- `raft7` (3-node Raft, leader kill-9 mid-CREATE-ROLE): privileges
  and logins identical on every node (`mismatches: []` both phases),
  `.roles` md5 identical on all nodes after leader restart; the
  mid-killed CREATE did not commit anywhere. (Same-binary nodes;
  a genuinely mixed-version old/new Raft pair was not built this
  round — see not-done.)
- SASLprep real clients vs ES SCRAM (port 21852): roles created with
  NFC `pässwörd12!A` and ASCII `Pass12345678!x`. psql (libpq 18):
  NFC ok, NFD ok, fullwidth `Ｐａｓｓ１２３４５６７８！ｘ` ok, wrong
  password refused. psycopg 3.3.10: NFD ok, fullwidth ok. pgjdbc
  42.7.4: NFD ok, NFC ok, fullwidth ok. Wrong-password control
  refused by psql.
- Crafted-verifier storm (`scripts/roles8repro/storm8.py`): iterations
  0/1/4096/4294967295, 1MiB salt, short keys all accepted at CREATE
  (verifier passthrough) and fail login fast (<=0.03s); bad-base64
  salt/key refused at CREATE with 22023. Server stayed responsive
  (fresh superuser SELECT 1 <=0.02s) after every case including
  4294967295 — SCRAM verify uses the stored keys and never recomputes
  PBKDF2 at the stored iteration count, so no hang/burn was observed.

## Speed vs main (laptop, quiet)

Laptop `~/bench/run/quiet`, load <2 at start, 5 alternations, 1M-row
table (`scripts/roles8repro/timing8.py`, adapted timing7; medians,
seconds). Both binaries built fresh on the laptop in `/dev/shm`
targets: roles8 from this worktree, main from a tar of the main
checkout (excluding `.git`, `target`, `kdb.md`, `bench-private`).
Labels in the raw JSON are the harness's `r7_*` names.

| workload | roles8 super | roles8 reader | roles8 writer | main super |
|---|---|---|---|---|
| point (1000x point SELECT) | 1.510 | 1.500 | — | 1.460 |
| agg (20x full-scan aggregate) | 6.530 | 6.516 | — | 6.361 |
| insert (100x1000 rows) | 0.153 | — | 0.130 | 0.100 |
| copy (200k rows COPY IN) | 0.085 | — | 0.083 | 0.081 |

Reads are within ~3% of main (point 1.510 vs 1.460, agg 6.530 vs
6.361); insert shows a small absolute delta (0.153 vs 0.100s per
100k rows); copy is at parity. No regression signal beyond noise on
the read paths the R8 changes touch (privilege checks are plan-time,
not per-row).

## Gates

- fmt: `cargo fmt --check` clean.
- clippy: `cargo clippy --all-features --tests -- -D warnings` clean.
- Targeted (`roles auth_hardening pg_protocol memlimit set_validation`):
  run 1 partial (one pg_protocol connect flake under parallel load;
  pg_protocol alone then 39/39), runs 2 and 3 fully green:
  auth_hardening 4, memlimit 13, pg_protocol 39, roles 57,
  set_validation 2 — 0 failed.
- Full suite (`cargo test --all-features`, suite slot): **two clean
  runs on the final code, both 2404 passed / 0 failed / 25 ignored**
  (R7 was 2400; +4 new R8 tests). An earlier first attempt was
  invalidated by the worker's own mid-run executable cleanup
  (see Not done) and discarded.

## Not done / risks

- Mixed-version Raft (old R7 binary + new binary in one cluster)
  not built this round; same-binary Raft .roles replication proven.
- Pre-fix catalogs that already contain a membership in `esuyo`
  granted by a CREATEROLE holder keep it (SET ROLE would still
  succeed for such a role) — data remediation is an operator action,
  out of scope here.
- Renamed bootstrap: the virtual `esuyo` superuser resurrects after
  a rename (pre-existing semantics); both names are now protected
  from non-superuser administration.
- `has_*_privilege(..., 'esuyo', ...)` under-reports the virtual
  bootstrap's privileges (safe direction; compat note only).
- ARRAY subquery evaluation still does not exist for authorized
  callers (pre-existing Unsupported; unauthorized callers now get
  the collector's 42501 first).
- Timing alternations reduced actor set is the R7 harness's (super /
  reader / writer on roles8, super on main); no follower-node actor.
- Suite run 1 was invalidated by the worker's own disk-cleanup
  deleting test executables mid-run ("No such file or directory" on
  later targets); it was rerun clean (see Gates). No test was
  deleted by anything else; the lesson is recorded here rather than
  silently re-run.

## Cleanup commands (server, own dirs only)

    for p in 21851 21852 21853 21856 21857 21858 21861; do fuser -k ${p}/tcp 2>/dev/null; done
    rm -rf ~/bench/wt-fix-roles7-srv/run8 ~/bench/wt-fix-roles7-srv/crash7 ~/bench/wt-fix-roles7-srv/raft7
    find ~/bench/wt-fix-roles7-srv/target/debug/build/esuyo-tsdb -path '*/out/*' -maxdepth 4 -type f -executable -delete

Laptop: `rm -rf ~/bench/wt-fix-roles8-laptop /dev/shm/roles8-target-ours /dev/shm/roles8-target-main /dev/shm/fix-roles8-run`
