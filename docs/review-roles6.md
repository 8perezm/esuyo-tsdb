# Independent security review round 6 — roles / privileges / authentication

Reviewer: independent security review (round 6). Date: 2026-12-16.
Target: `review-roles6` worktree, branched from `fix/roles4` merged with
`main` (HEAD `996ab43`, fix commit `67c5721`). The review itself modified
no product files; the **fix addendum** at the end records the R6-1/R6-2/
R6-3/R6-4(partial) fixes made in this worktree on the leader's instruction
(`src/sql/plan.rs`, `src/sql/exec.rs`, `src/sql/roles.rs`,
`src/sql/pg_compat.rs`, `tests/roles.rs`), re-verified at runtime.
Runtime work on `miguel@192.168.5.40` under
`~/bench/wt-review-roles6-srv` (loopback ports 19950-19999): PostgreSQL 18.7
oracle `127.0.0.1:19951` (SCRAM, `miguel`/`pgpw`), this branch's release
build on `127.0.0.1:19952` (SCRAM, bootstrap `esuyo`/`bootpw`).
Harness: `scripts/review_roles6/` (`util6.py`, `attack6.py`, `matrix6.py`,
`race6.py`, `connlimit6.py`); raw outputs in `scripts/review_roles6/results/`.

Round-6 scope was the round-5 fix: the single exhaustive privilege collector
(`priv_collect`, `src/sql/roles.rs`), subquery checks wired into
INSERT/UPDATE/DELETE/USING/RETURNING/CTAS/UDF inlining, `ALTER ... OWNER TO`,
view column lists, correlated subqueries in views, the optimistic role-catalog
commit + group-commit `.roles` persist + Raft proposal-ticket sequencer,
and the atomic CONNECTION LIMIT login reservation (`src/pg/mod.rs`).

**The R5-1 hole is confirmed fixed** (scalar/IN/EXISTS/ANY/ALL subquery
column leaks, `attack6.py subq*` 34/34 OK vs PG). But the collector has a
new bypass of the same class through **column-alias renaming**, plus three
smaller divergences. Findings below, worst first.

## Findings

### R6-1 (HIGH, privilege escalation / data disclosure) — Column-alias lists rename an ungranted column to a granted name

`priv_collect` attributes referenced columns by the *output* name in
`CombinedColumn.name` (`priv_attribute_select`, roles.rs:5984-5990), but the
planner applies `FROM t AS tt(b, a, c)` column-alias renames to that very
field (`apply_column_aliases`, plan.rs:7575-7587, called for table/view/join
sources at plan.rs:6101/8098/8266…). A role with `SELECT (a)` only can rename
physical column `b` to `a` positionally and pass the column check while
reading `b`. The single-table fast path (source `None`, original schema) is
not affected; the join/view/complex-source paths are.

Minimal repro (PG 18.7: `42501 permission denied`; this branch returns the
hidden values). Setup both engines: `t6(a int, b text, c int)` rows
`(1,'x',10),(2,'y',20),(3,'z',30)`; `v6 AS SELECT a,b,c FROM t6`;
`u6(a int, d text)`; role `sela6` with `GRANT SELECT (a) ON t6` +
`GRANT SELECT ON u6`; role `viewa6` with `GRANT SELECT (a) ON v6`.

```sql
-- as viewa6 (view path, verbatim data leak):
SELECT vv.a FROM v6 AS vv(b, a, c);                    -- ES: ('x'),('y'),('z')   [b!]
SELECT vv.a FROM v6 AS vv(b, a, c) WHERE vv.a='x';     -- ES: ('x')
-- as sela6 (join path, hidden column c read through the join):
SELECT tt.a FROM t6 AS tt(x1, y1, a) JOIN u6 ON tt.a = u6.a WHERE tt.a = 20;
                                                       -- ES: (20)  [c=20, no SELECT(c) grant]
```

Evidence: `attack6.py` `valg0/valg1` (view, actual hidden values),
`alias3/alias4` (table join ON over renamed column), matrix6 alias shapes
(5 SECURITY). The same mis-attribution applies anywhere `CombinedColumn.name`
was renamed: `priv_source_output` for join ON/USING/window joins
(roles.rs:6037-6114) also uses the renamed names.

### R6-2 (LOW, check bypass, no data observed) — `ARRAY(SELECT …)` subqueries skip the privilege walk

`SELECT ARRAY(SELECT b FROM t6)`, `SELECT unnest(ARRAY(SELECT b FROM t6))`
and `a = ANY (ARRAY(SELECT a FROM t6 WHERE b='x'))` are *allowed* for roles
with no SELECT grant at all (even `none6`) where PG 18.7 returns `42501`.
On this build the ARRAY-subquery folds to NULL (results are `None`/empty —
no hidden values were returned in any tested shape), so this is a
collector-coverage bypass without observed disclosure: the form never
becomes an `Expr` subquery node for `priv_walk_expr`/`collect_subqueries`
to visit (cf. plan.rs:10489 uncorrelated-constant rewriting). If that
folding ever materialises the subquery, R6-2 becomes R6-1. Evidence:
matrix6 `unnest` 17 SECURITY + `ANY(ARRAY…)` 3 SECURITY; targeted re-probes
in the session log (ES `('ok', [('None',)])` vs PG `42501`).

### R6-3 (LOW) — `pg_stat_statements` readable by any login role

Any authenticated role (`none6` included) can `SELECT * FROM
pg_stat_statements` and receives the server's aggregate statement statistics
(query kinds, call counts, total/mean/max times for *other* users' work).
PG requires superuser/`pg_read_all_stats` (in this oracle the extension
view does not exist at all — `42P01` — so the differential is partly an
oracle artifact; the ES-side fact stands on its own: unprivileged read of
cross-user activity metadata). Evidence: attack6 `cat10`, matrix6 ×10.
Other catalog probes matched PG: `pg_authid`/`pg_shadow` superuser-only,
`pg_roles.rolpassword` masked `********`, `pg_stat_activity` rows as PG.

### R6-4 (LOW) — `ALTER ROLE x SET …` / `RESET …` acked for any role; any role may CREATE objects

* `ALTER ROLE sela6 SET x=1` succeeds (`ALTER ROLE`) for every login role
  incl. `none6`; PG: `42501` (others) / `42704` (unrecognized GUC).
  Code: roles.rs:4231-4240 accepts SET/RESET as documented no-ops *before*
  the `can_admin_role` check at :4246. Nothing is stored (role config is
  out of scope), so impact is a misleading ack, not a stored-config attack.
* CTAS / CREATE VIEW / CREATE TABLE: any login role may create objects in
  the single `public` schema (`LogicalPlan::Create => Ok(())`,
  roles.rs:6732). PG 18 denies non-owners `42501 … for schema public`
  (PG15+ public-schema CREATE is owner-only by default). 5 matrix6
  SECURITY rows (schema-CREATE, not data access — the underlying SELECT
  checks themselves matched PG).

### Code-level observations (not reproduced at runtime in this window)

* **Optimistic-install rollback is version-guarded only**
  (`rollback_role_install`, roles.rs:3443-3453): if mutation B chains onto
  optimistic mutation A before A's commit fails/cancels, B's snapshot
  (containing A) can still commit — A takes effect despite its client
  seeing an error. The author documents this ("a deviation confined to the
  cancel/error race"). Standalone `.roles` persist failures are swallowed
  by the object-lifecycle hooks (`note_object_created` etc.,
  roles.rs:2610/2645/2717: `let _ = persist_roles_coalesced(...)`) — the
  in-memory owner/default-privilege install survives but may not be
  durable, silently reverting ownership after restart.
* `install_role_catalog` (roles.rs:2463-2474) uses `<` (not `<=`) version
  guard: an equal-version snapshot replaces the live catalog. Combined
  with `object_created_record` deriving `version+1` from a snapshot read
  outside the ticket sequencer (roles.rs:2546-2561), a CREATE TABLE batch
  racing a role mutation can in principle clobber the optimistic install
  locally. Not triggered in the standalone races below; the Raft race was
  not run in this window (see Limitations).

## Verified correct / no defect found at runtime

* **Differential matrix (`matrix6.py`): 3,230 probes** (10 actors ×
  ~155 read templates × {table, view} + mutation/COPY-less DML subset +
  catalog/sequence/LISTEN probes) vs PG 18.7: **OK 3,152, SECURITY 51,
  AVAIL 27, INFO 1**. All 51 SECURITY are R6-1 (5), R6-2 (20), R6-3 (10),
  R6-4 (16). No other allow/deny divergence: R5-1 subquery set, DISTINCT ON,
  GROUP BY/HAVING, window + aggregate ORDER BY, FILTER, joins (incl.
  ASOF shape), set ops, CTEs, correlated EXISTS, LATERAL, FOR UPDATE/SHARE,
  EXPLAIN/ANALYZE, INSERT…SELECT, INSERT VALUES subqueries, ON CONFLICT
  DO UPDATE reads, RETURNING (+ subqueries), UPDATE…FROM, DELETE…USING,
  column-level INSERT/UPDATE grants, sequence USAGE/SELECT gating,
  LISTEN/NOTIFY — all match PG. AVAIL 27 are unsupported forms
  (TABLESAMPLE, `generate_series` scalar-subquery arg, `mode()` WITHIN
  GROUP, unqualified `count(*) FROM v` shape, `extract(epoch…)`), not
  privilege holes.
* **View owner-rights + column lists**: view ACL enforced with owner-rights
  evaluation of the defining query (R6-1 aside); `CREATE VIEW v(c1,c2) AS …`
  and correlated subqueries in views no longer error (no AVAIL rows for
  those shapes in attack6).
* **Catalog masking**: `pg_authid`/`pg_shadow` superuser-only; `pg_roles`
  shows `********`; no password verifiers to non-superusers in any probe.
* **Standalone role-DDL race (`race6.py`)**: 10 rounds × (20 threads × 3
  CREATE ROLE + 10 concurrent REVOKEs + 30 logins + GRANTs during DDL):
  0 errors, 0 lost roles, 0 hung workers; round latency 0.1–1.6 s.
  The R5-4 multi-second stall did not reproduce in this sample.
* **CONNECTION LIMIT (`connlimit6.py`)**: limit-1 role with the slot held —
  50 racing logins admitted 0; after a 50-attempt wrong-password storm and
  100 half-open socket slams, fresh logins succeed immediately (no leaked
  reservations); limit-2 role refuses a third concurrent login while two
  are held. (Refusals surfaced to psycopg without SQLSTATE in this harness,
  so counts classify by exception, not by `53300`.)
* **Crash/format compat by inspection**: `.roles` stays `ESUYO-ROLES-V1`
  with the same record lines; WAL kind 33 unchanged
  (`docs/WAL-KINDS.md`); old catalogs parse via the existing legacy-grantor
  synthesis. No format change was found in the fix diff.
* **`stringprep` dependency** (owner acceptance still pending): Cargo.toml:43-46
  pins `stringprep 0.1` (lock: 0.1.5), already transitive via pgwire.
  It is the `sfackler/rust-stringprep` crate (MIT/Apache-2.0 dual,
  Apache-2.0-compatible with this project's Apache-2.0 license; small —
  one crate, data tables for RFC 3454/4013; last upstream activity is old
  but the crate is stable and also used by sqlparser/postgres-types).
  SASLprep behaviour itself was not re-probed at runtime this round
  (unit parity lives in `tests/roles.rs:1755+`, not run here).

## Fix addendum (same session, after the first report)

On the leader's instruction the three fixable findings were fixed in-tree
(this worktree only; classification of the remaining items is below):

* **R6-1 fixed**: `CombinedColumn` gains `physical_name` (plan.rs) — the
  relation's own column name. FROM-clause renames
  (`apply_column_aliases`, all sites) never touch it; only
  relation-defining renames do (view column lists, CTE definition
  lists, via new `apply_relation_column_aliases`). The collector now
  attributes by physical name everywhere: `priv_attribute_select`,
  `priv_source_output` (now `(table, physical, output)` triples; USING
  matches on output, grants on physical) and join/window-join ON
  attribution. Regression tests: `r6_column_alias_rename_cannot_hide_ungranted_column`.
* **R6-2 fixed**: the pg_compat `ARRAY(SELECT …)` → NULL degrade
  (pg_compat.rs) now applies only when the subquery references no real
  user table/view (`extract_from_tables` + `table_exists`/`view_exists`
  gate; catalog TVFs like `pg_catalog.unnest` still degrade, keeping
  psql describe shapes). User-table ARRAY subqueries reach the planner
  and are refused/checked. Test: `r6_array_subquery_over_user_tables_not_erased`.
* **R6-3 fixed**: `pg_stat_statements` is superuser-only in both
  `check_query_select` and `check_sql_tables_select` (roles.rs).
  Test: `r6_pg_stat_statements_superuser_only`.
* **R6-4 partially fixed**: `ALTER ROLE … SET/RESET` now checks
  self/superuser/role-admin before the no-op ack (roles.rs:4231).
  Test: `r6_alter_role_set_requires_self_or_admin`. The CREATE-object
  schema privilege (any login may create in `public`) is left as the
  documented single-schema model divergence.
* Re-verified on the fixed release build: `attack6.py` **0 SECURITY**
  (was 5); `matrix6.py` **3,230 probes: OK 3,190, SECURITY 8, AVAIL 32**
  — the 8 are the schema-CREATE model class (5), a fully-granted actor
  name-resolution compat (`t6.c` referenced under alias; PG errors,
  ES answers), and self `ALTER ROLE SET` of an unknown GUC (PG 42704,
  ES no-op ack). No privilege escalation remains in the matrix.
  `results/postfix/` holds the post-fix JSON (`attack6.json`,
  `matrix6.json` + `.out` summaries); `results/` holds the pre-fix JSON.

## Gates

Run on the server (`CARGO_BUILD_JOBS=6`, leader's flock; suite-slot rule
followed for full tests):
* `cargo build --release --all-features`: **PASS** (both pre- and
  post-fix; one pre-existing linker-stderr warning only).
* `cargo fmt --check`: **PASS**.
* `cargo clippy --all-features --all-targets -- -D warnings`: **PASS**
  (post-fix).
* `cargo test --all-features --no-fail-fast`: run 1 (post-fix):
  2,206 passed, **2 failed** — my new R6-1 test's invalid control
  (`SELECT a` after renaming `a` away) and the psql16 transcript
  (R6-2 gate initially blocked the `pg_catalog.unnest` catalog-TVFs
  shape). Both fixed; targeted reruns pass (`--test roles r6_`: 4/4;
  `psql16_transcript_replay_all_stages`: ok). Run 2 (final, suite slot 1):
  `fmt_exit=0`, `test_exit=0`, **2,208 passed / 0 failed / 25 ignored**.
  Test executables deleted after every run per the disk rule.

## Performance

**Not measured this round.** A/B/A/B timing (server superuser/role point
SELECT, 5M aggregate, 100k INSERT vs `~/bench/review-int14/esuyo-server`)
requires quiet laptop windows that were not available before the deadline;
no numbers are claimed.

## Limitations — what was NOT done (exact follow-up commands)

The items below were not executed in this session (the full-suite gate in
fact ran to completion after the 07:40 UTC cut, finishing ~08:00 UTC with
2,208/0/25; these limitations remain open). Each is a ready-to-run command
for a follow-up worker (server = miguel@192.168.5.40 as above, or laptop
per the load rules):

1. `race100.py` ×100 standalone + replicas=1 + 3-node Raft (author did not
   re-run either): adapt `scripts/review_roles5/race100.py` to port 19952
   (`R6ROOT`/`util6`), run `ROUNDS=100`. This round ran 10 standalone
   rounds only (`race6.py`, `results/race6.json`).
2. 300× `kill -9` during role DDL + restart equality vs acknowledged set:
   adapt `scripts/review_roles4/crash_roles.py`; not run (only the R5-era
   300× result is on record).
3. Raft failover mid-DDL byte-identity + leader SIGSTOP / cancel-mid-commit
   / EIO-shim (`scripts/review_backup/eio_shim.c`) / `RLIMIT_FSIZE` on
   `.roles`: not run. The rollback-chaining hazard (code observation
   above) needs a targeted cancel race: cancel a CREATE ROLE while a
   dependent GRANT chains onto its optimistic install, then check
   `.roles`/followers for the cancelled role.
4. `gateway5.py` (read-only gateway role, 17 checks): not re-run this
   round. Run `scripts/review_roles5/gateway5.py` against trust backend
   19953 + gateway on 19957 with this branch's `esuyo-gateway` binary.
5. SCRAM wire spoofing (channel-binding/nonce/proof replay, stored-key-as-
   password, md5/cleartext downgrade, NUL/empty/NFKC passwords):
   wrong-password and half-open storms were covered by `connlimit6.py`;
   crafted SASL messages were not sent. `password_parity.py` (round 4)
   covers SASLprep normalisation parity.
6. `ALTER … OWNER TO` deeper semantics (old-owner privilege retention,
   DROP ROLE 2BP01 / DROP OWNED / REASSIGN OWNED), `pg_dump -s` | psql,
   psycopg/asyncpg/pgjdbc/SQLAlchemy login+introspection, old-data-dir /
   mixed-version `.roles` apply, SQL PREPARE/EXECUTE (unimplemented on
   both the fix and, per PG, an AVAIL gap here), UDF-at-CALL-time
   owner-vs-caller rights beyond the inlined-body shapes in attack6,
   generated-column/CHECK-expression evaluation during INSERT by a
   restricted role: **not probed this round** (no SECURITY rows appeared
   for the shapes that were probed; absence is not proof).

## Repro index

* `attack6.py` → `results/attack6.json` (94 targeted probes; R6-1/R6-3).
* `matrix6.py` → `results/matrix6.json` (3,230 probes; R6-1..R6-4).
* `race6.py` → `results/race6.json` (10-round standalone race, clean).
* `connlimit6.py` → `results/connlimit6.json` (limit storms, no leaks).
* Extra one-off probes (ARRAY-subquery forms, table-join alias oracle with
  `u6` rows 10/20) are quoted inline in R6-1/R6-2; rerun via the snippets
  in the harness docstrings against ports 19951/19952.
* Post-fix re-verification: `results/postfix/attack6.json` (OK 93, AVAIL 1,
  SECURITY 0 of 94) and `results/postfix/matrix6.json` (OK 3,190, AVAIL 32,
  SECURITY 8 classified non-escalations, INFO 1; total 3,231 probe rows).

## Cleanup state

* Server: ES (19952, own PID 889454) and PG oracle (19951, `pg_ctl stop`)
  stopped; verified no listeners on 19900-19999 afterwards, no own server
  processes remain. Post-fix evidence copied to `results/postfix/`. Test
  executables were deleted after every test run (`find … -executable -delete`,
  final run printed `cleaned`). Remaining own dirs at handover: `target/`
  (2.4G), `run/` (105M, pgdata/esdata), `scripts/` (1.5M), `src/`, logs —
  deletion via `rm -rf ~/bench/wt-review-roles6-srv/target
  ~/bench/wt-review-roles6-srv/run ~/bench/wt-review-roles6-srv/scripts`
  is a leader follow-up (file-deletion commands are permission-blocked for
  this worker). Disk: 72G free on `/` at handover (floor 22G).
* Laptop: untouched (no builds run there; `/dev/shm` was full of other
  workers' targets at 1.8G free, so the release build ran on the server).
* Worktree: `docs/review-roles6.md` and `scripts/review_roles6/**` added;
  fix addendum modified `src/sql/plan.rs`, `src/sql/exec.rs`,
  `src/sql/roles.rs`, `src/sql/pg_compat.rs`, `tests/roles.rs`.
  Nothing committed.
