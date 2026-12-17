# Independent review round 3 — roles at RUNTIME (gateway, Raft, backup, performance)

Reviewer: adversarial runtime reviewer. Date: 2026-12-15. Target: `feat/roles`
in worktree `review-roles3` (release binaries built from this branch, commit
as copied to the server). **Product source and tests were NOT modified.** All
work was done under `~/bench/wt-review-roles3-srv` on `miguel@192.168.5.40`
(loopback only, ports 19900–19949, time-bounded, all spawned processes
stopped at the end). Differential oracle: a private PostgreSQL 18 server on
127.0.0.1:19900 (SCRAM, superuser `miguel`/`pgpw`). esuyo under test on
127.0.0.1:19910 (SCRAM, bootstrap `esuyo`/`bootpw`), a single-node leader on
19920 (+ repl 19921) and gateway on 19930. Harness: `scripts/review_roles3/*.py`
(psycopg 3, `PYTHONPATH=$HOME/bench/pyclient`); raw JSON beside each script.

This round deliberately does **not** repeat round 1 (`docs/review-roles.md`)
or the parallel worker's N1–N9 (`docs/review-roles2.md`, not present in this
worktree). Round 2's "Not covered" list defined the scope here.

---

## Confirmed findings

### R3-1 — HIGH: an established `COPY … WITH (SUBSCRIBE)` keeps delivering rows after `REVOKE SELECT`

A subscription is authorized **once**, when it starts
(`src/pg/subscription.rs`, `build_plan` → `check_plan_privileges_for_session`
line 409 and `check_copy_privilege` line 538). The long-lived producer loop
(`start_subscription`, lines 1201–1417) never re-checks the session's
privileges. Consequently a role that starts a live subscription while it holds
`SELECT` continues to receive every subsequent committed row after the
administrator revokes `SELECT` — a durable read-privilege bypass. The same
session's ordinary `SELECT` is correctly denied immediately (`42501`).

**Minimal repro** (`scripts/review_roles3/subscribe_revoke.py`; esuyo 19910):

```
-- superuser:
CREATE TABLE sub_t(a LONG); INSERT INTO sub_t VALUES (1);
CREATE ROLE sub_r LOGIN PASSWORD 'subpw'; GRANT SELECT ON sub_t TO sub_r;
-- client as sub_r (background thread):
COPY sub_t TO STDOUT WITH (FORMAT binary, SUBSCRIBE);   -- feed established
-- superuser, while feed is live:
INSERT INTO sub_t VALUES (42);        -- control row: delivered
REVOKE SELECT ON sub_t FROM sub_r;
SELECT a FROM sub_t;                  -- as sub_r: 42501 (correct)
INSERT INTO sub_t VALUES (777777);    -- as superuser
```

Observed: the control row `42` is delivered; after `REVOKE`, the direct
`SELECT` is denied with `42501`, **but the row `777777` (8-byte big-endian
`0x00000000000bddf1`) is still delivered on the live COPY stream**.
`no-select-start` control: a role with no grant cannot start the subscription
(`42501`), so the gap is specifically the missing *revalidation* after start.

Expected behaviour: a `REVOKE` must take effect on all read paths, including
already-open streaming feeds; the producer should re-check the session's
`SELECT` privilege before emitting each batch (or tear the stream down when
the privilege is revoked, as row/DDL locks and `DROP ROLE` already do).

Impact: an administrator who revokes a compromised reader believes access is
cut off, but that reader's open subscription keeps exfiltrating all new rows
indefinitely. Severity HIGH (confidentiality), analogous to round-1 S1.

### R3-2 — MED/LOW: no SASLprep — a non-NFC password cannot be presented in canonical form (PG 18 parity)

`src/sql/roles.rs::make_verifiers` hashes `password.as_bytes()` verbatim and
`verify_cleartext` / the SCRAM handshake likewise use raw bytes; there is no
SASLprep implementation anywhere (grep for `saslprep` in `src/` is empty).
PostgreSQL 18 applies RFC 4013 SASLprep (NFC normalisation) to SCRAM passwords
both at `CREATE/ALTER ROLE … PASSWORD` and at login.

**Minimal repro** (`scripts/review_roles3/password_parity.py`; PG 19900 vs ES
19910): store an NFD password (`"pa\u0308ss"`, `a` + combining diaeresis):

```
CREATE ROLE p_nfdstore LOGIN PASSWORD 'pa<U+0308>ss';
-- login presenting the canonically-equivalent NFC form "p<U+00E4>ss":
```

| | PG 18 | esuyo |
|---|---|---|
| NFD-stored password, NFC presented | login **succeeds** (both normalised to NFC) | login **fails** `28P01` |

(psycopg itself applies SASLprep client-side, so the presented bytes are NFC;
esuyo stored the raw NFD bytes, hence the mismatch.) NFC-stored/NFD-presented
and NFC/NFC cases agree on both. This is a compatibility/availability defect
(not an escalation): roles created with decomposed unicode passwords cannot
authenticate with the normal form a PG client would send.

### R3-3 — LOW (message only): password-failure text omits the role name

On SCRAM/MD5/cleartext failure esuyo emits
`FATAL: Password authentication failed for user ""` (empty), while PG 18 emits
`FATAL: password authentication failed for user "<name>"`. The SQLSTATE class
is equivalent; only the text and capitalisation differ. Captured in
`password_parity.json`.

---

## Verified correct (no defect found at runtime)

* **Gateway identity forwarding / escalation.** Through the gateway
  (19930, cleartext client auth, single leader backend), `reader` can `SELECT`
  its granted table but is refused `INSERT` (`42501`) and refused `SELECT` on
  a table it has no grant for (`42501`); `plain` (no grants) is refused;
  `writer` can `INSERT`. `SET SESSION AUTHORIZATION esuyo`, `SET ROLE esuyo`,
  `SET ROLE writer` are all refused (`42501`) and do **not** unlock protected
  data on the same connection. `DISCARD ALL`, `RESET ROLE`, `RESET ALL`,
  `SET ROLE NONE` do not elevate: subsequent protected `SELECT`/`INSERT`
  remain denied (`42501`). (`gateway_runtime.py`.)
* **Pooled-backend reuse / cross-user state.** Backend connections are held
  per client `Session` (`src/gateway/session.rs`, `backends:
  HashMap<usize, BackendConn>`), not shared across clients. Runtime: user A
  (`writer`) set `DateStyle = German, DMY` and cached a prepared statement;
  after A disconnected, user B (`reader`) observed the default `ISO, MDY`,
  could not execute A's prepared statement (`42501`), and remained restricted
  to its own grants. Repeated disconnect/reconnect alternating `reader`/
  `plain` on the same gateway never leaked privileges. Identity statements
  (`SET ROLE`, `SET SESSION AUTHORIZATION`) are explicitly excluded from
  `session_sets` replay (`session.rs:1300-1316`), so a forged identity cannot
  be replayed onto a fresh backend. (`gateway_runtime.py`,
  `gw_state_values.py`.)
* **Password handling parity** (all OK on PG 18 vs esuyo, SCRAM/TCP):
  empty password, `PASSWORD NULL`, 5000-character password (correct and
  wrong), expired and future `VALID UNTIL`, `NOLOGIN`, `CONNECTION LIMIT 1`
  (second connection refused), unknown user vs wrong password (both `28P01`
  class; measured ~3.7–4.8 ms, no meaningful timing oracle).
  `password_encryption`/SCRAM iterations are 4096 on both. Only the NFD case
  (R3-2) and message text (R3-3) differ. (`password_parity.py`.)
* **Metrics/admin endpoints.** `/health`, `/ready`, `/metrics` are
  unauthenticated but bind loopback by default (`src/ops.rs::
  validate_metrics_addr`) and their rendered content contains only counters
  and gauges (`render_prometheus`) — no table data, role names, or cluster
  secret. Replication v2 refuses peers without the cluster secret on
  non-loopback addresses (`src/repl/net.rs`).

---

## Not covered / limitations (time and environment)

* **Raft failover of the role catalog — partial.** A 3-node Raft cluster was
  brought up (`scripts/review_roles3/raft_role_failover.py`, ports 19971–19983)
  and, on the elected leader, `r_ok` (granted `SELECT`), `r_no` and `r_rev`
  (granted then revoked) were created. Before the kill the leader enforced all
  three correctly (`r_ok` reads, `r_no`/`r_rev` `42501`). After `SIGKILL` of the
  leader, my harness did not observe a survivor accepting writes within 60 s,
  so **post-failover privilege enforcement and follower-lag windows were not
  verified** (the ad-hoc harness is inconclusive, not a product finding). A
  separate manual launch confirmed a healthy 3-node election (node 1 leader,
  term 1) via `admin status`, so the cluster itself works. Random-point
  kills during GRANT/CREATE/DROP and stale-replica read-windows remain open.
  Source-only note: catalog changes flow through WAL kind 33 and are applied
  in `src/repl/apply.rs`.
* **Backup/restore of roles — verified correct.** A role `rr` with `GRANT
  SELECT` survived an offline `admin backup` → `admin restore` onto a fresh
  node: `rr` could `SELECT` the restored table
  (`scripts/review_roles3/backup_restore_roles.py`). Both commands returned 0
  (`BACKUP files=6`, `RESTORE files=6`). A stale `.roles` deliberately merged
  into a live catalog was not tested; a stale *backup* restores stale
  privileges by design (`docs/OPERATIONS.md §2`). Snapshot/replica bootstrap
  of roles was not exercised.
* **Channel binding**: esuyo refuses `p=…` gs2 headers and accepts only
  `n,,`/`y,,`; no TLS listener is offered, so `channel_binding=require` is not
  applicable here. Not differentially tested against PG over TLS.
* **LISTEN/NOTIFY channel payload privacy**: no per-channel ACL model exists
  in either engine; not exercised.
* **MD5/cleartext wire parity** against PG 18 (`password_encryption=md5`)
  was not run; only SCRAM was compared end-to-end. Gateway cleartext/MD5
  verify against the stored SCRAM verifier in source (`session.rs`).
## Performance (old binary vs this branch's release build)

`scripts/review_roles3/perf_compare.py`, 5,000,000-row table (`LONG,SYMBOL,
DOUBLE`) loaded by COPY, aggregate `count/sum/avg/min/max` (median of 3
client-side wall-clock runs), then 100,000 single-row INSERTs in psycopg
pipeline mode. Alternating runs under the shared slot locks, on
`miguel@192.168.5.40`. Raw JSON: `scripts/review_roles3/perf_results/`
(`new5m.json`, `old5m.json`). Old binary:
`~/bench/review-int14/esuyo-server`; new: this worktree's release build.

| metric | old (int14) | new (roles3) |
|---|---|---|
| COPY load 5M rows | 7.26 s | 3.90 s |
| aggregate, superuser (median) | 7.04 ms | 7.38 ms (+4.8%) |
| 100k single-row INSERTs | 53.5 s (1,870/s) | 197.9 s (505/s) |

**These numbers are noisy and cannot support a pass/fail on the stated
<2% / <5% budgets.** The aggregate samples vary widely (old best 5.72 ms vs
median 7.04; new best 7.37 vs median 7.38), only one A/B pair was taken per
configuration, and the "role path" comparison is **invalid**: the old binary
rejects `CREATE ROLE … LOGIN` (`parse error … found LOGIN`), so it has no
role catalog and its "role" aggregate actually ran as the bootstrap user.
The single-row INSERT comparison is likewise confounded (the two binaries
are different feature baselines, not an isolated roles-only delta). No
role-path overhead percentage is claimed. A clean A/B/A/B runs-under-quiet
measurement with a roles-aware baseline is needed before concluding.

---

## Repro index

* `password_parity.py` → `password_parity.json` — PG18-vs-esuyo SCRAM matrix
  (R3-2, R3-3, verified-correct set).
* `subscribe_revoke.py` → `subscribe_revoke.json` — R3-1 live-feed leak.
* `gateway_runtime.py` → `gateway_runtime.json`,
  `gw_state_values.py`, `gw_setup.py` — gateway identity/pooling checks.
* `util.py` — shared connection/outcome helpers.
* `perf*.py` / `perf_results.txt` — performance comparison.
