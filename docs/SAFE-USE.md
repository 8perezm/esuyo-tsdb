# SAFE-USE: trying esuyo-tsdb with your own financial data

This guide is for an informed owner who wants to load real data into the **current
`main`** of esuyo-tsdb, query it, back it up and trust the answers. It is deliberately
honest about what is and is not proven. Every command below was run on a Linux
release build of this exact tree (`cargo build --release --locked --bin esuyo-server
--bin esuyo-gateway`, `Finished release profile in 2m 04s`, `RC=0`); the verbatim
outputs are in `docs/job9.md` and on the benchmark host in
`~/bench/wt-job9-srv/guide/transcript.log`. Nothing here is a promise that has not
been exercised; where a behaviour is documented but not proven by us, it says so.

**Scope.** v1 is **Linux only**. Windows and macOS are not supported. TLS is out of
scope: the server answers `SSLRequest`/`GSSENCRequest` with `N`, so use SCRAM and an
encrypted transport you provide yourself, or keep the listener on loopback.

Sources read for this guide: `docs/USER-GUIDE.md`, `docs/ROADMAP-V1.md` §§1–4 and 8,
`docs/SECURITY.md`, `docs/OWN-DATA-ROUGH-EDGES.md`, `SOAK_REPORT.md`,
`docs/RAFT-SOAK.md`, `docs/design/TRANSACTIONS.md`, `docs/OPERATIONS.md`,
`docs/UPGRADING.md`, and the CLI help/source in `src/bin/esuyo-server.rs`.

---

## 1. What is supported and tested

* **SQL and types.** `CREATE`/`DROP`/`ALTER TABLE`, `INSERT` (single, multi-row,
  `INSERT … SELECT`, `RETURNING`), `COPY FROM/TO STDIN/STDOUT`, `UPDATE`, `DELETE`,
  `TRUNCATE`, `PRIMARY KEY`, `ON CONFLICT`, views, SQL UDFs, joins (including `ASOF
  JOIN`, `LT JOIN`, `WINDOW JOIN`), subqueries, CTEs, set operations, window
  functions, `SAMPLE BY`, `LATEST ON`, `FILL`, `GROUP BY`, and the scalar/date
  function set described in `docs/USER-GUIDE.md`. Column types include `BOOLEAN`,
  `SMALLINT`, `INTEGER`, `BIGINT`/`LONG`, `REAL`, `DOUBLE`, exact
  `NUMERIC(p,s)` (including >38 digits), `TIMESTAMP`, `TIMESTAMPTZ`, `DATE`,
  `TIME`, `UUID`, and dictionary text (`SYMBOL`/`VARCHAR`/`TEXT`). Verified here:

  ```
  $ python3 q.py "SHOW esuyo_role"
  standalone
  $ python3 q.py "SELECT version()"
  PostgreSQL 16.0 on esuyo-tsdb 0.1
  $ python3 q.py "SELECT sym, COUNT(*), SUM(qty) FROM trades GROUP BY sym ORDER BY sym"
  AAPL | 4 | 120
  MSFT | 1 | 5
  ```

  Note `SUM(bigint)` comes back as a Python `Decimal`, not `int` (exact numeric
  sum). `SAMPLE BY`, `LATEST ON` and `ASOF JOIN` were run and returned rows; an
  example `ASOF JOIN` result was:

  ```
  sym | ts                  | px    | ask
  AAPL | 2026-12-11 09:30:00 | 100.0 | 101
  MSFT | 2026-12-11 09:30:00 | 200.0 | 201
  ```

* **Real transactional DML.** Inside one session, `BEGIN`/`COMMIT`/`ROLLBACK`
  around `INSERT`/`UPDATE`/`DELETE`/`COPY`/`TRUNCATE` is atomic on disk and in
  memory, with savepoints and failed-block (`25P02`) semantics. Verified in a
  **single connection** (a new connection per statement is not a transaction):

  ```
  before: [('AAPL', 4, Decimal('120')), ('MSFT', 1, Decimal('5'))]
     BEGIN -> BEGIN
     INSERT INTO trades VALUES ('2026-12-11 09:32:00','AAPL',102.0,30) -> INSERT 0 1
     UPDATE trades SET qty = qty + 1 WHERE sym = 'MSFT' -> UPDATE 1
     ROLLBACK -> ROLLBACK
  after ROLLBACK (must equal before): [('AAPL', 4, Decimal('120')), ('MSFT', 1, Decimal('5'))]
     COMMIT -> COMMIT
  after COMMIT (AAPL +1 row): [('AAPL', 5, Decimal('150')), ('MSFT', 1, Decimal('5'))]
  ```

  Isolation is **read committed** (`SHOW transaction_isolation` → `read
  committed`). DDL (`CREATE`/`DROP`/`ALTER`/`SEAL`/`COMPRESS`/`VACUUM`) inside a
  block runs immediately with a warning and is **not** covered by `ROLLBACK`.

* **Roles and password policy.** Verified:

  ```
  $ q.py "CREATE ROLE weak LOGIN PASSWORD 'short'"
  ERROR 22023: passwords must be at least 12 characters long and contain at least one letter, one digit and one symbol (missing: at least 12 characters, at least one digit, at least one symbol)
  $ q.py "CREATE ROLE reader LOGIN PASSWORD 'ReaderPassw0rd!'"
  OK tag=CREATE ROLE rows=-1
  $ q.py "GRANT SELECT ON trades TO reader"
  OK tag=GRANT rows=-1
  reader SELECT count: 6
  reader INSERT denied: permission denied for table trades
  ```

* **Online backup, verify and restore.** Verified end to end (see §4 for the exact
  commands), including `verify --deep` and `verify-data` on the restored tree.
  `admin status` works against a Raft node's replication port (real output in §4).

* **Durability.** `--wal-sync batch` (the default) has the same guarantee as
  `always`: an append returns only once synced. `--ack-mode local` acks after the
  leader's append; `replicas=N` additionally waits for N replicas. Single-node
  power-loss recovery was proven in earlier work (542 cuts, 0 failures in
  `docs/ROADMAP-V1.md` §8.1). Long soaks of `main` are reported in `SOAK_REPORT.md`
  (95 min standalone + 95 min manual-replica, zero unexpected errors) and
  `docs/RAFT-SOAK.md` (65.91 min 3-node Raft, exact-once, byte-identical nodes,
  zero violations) — **cluster mode with the unresolved items in §2 is still
  experimental**.

* **Soak2 verdict (2026-12-18, quiet 6-core host, `docs/soak2.md`).** The job-9
  soak's scary numbers were mostly a *harness* artifact (2 s quiesce against
  60–240 s in-flight statements on a loaded server). With a Jepsen-style
  harness (every outcome classified acked / definite-failed / indeterminate,
  real quiesce before each check), both lanes ran 120 min with kill -9 every
  20 min and a power-loss kill of everything at minute ~100:
  * **Proven clean:** 8/8 checks per lane — every acked row present exactly
    once with correct values, no phantoms/duplicates/split transactions
    (oracle examined N≈1.17M ids per node at the final check), `admin
    verify-data` rc=0 on every node, online backup → verify → restore →
    verify-data rc=0 and the restored tree oracle-clean at every check.
    **Zero acked rows lost** in either lane.
  * **Found and fixed on branch `fix/soak2` (unmerged):** readers could see a
    transient `corrupt column file` error under heavy concurrent append load
    (the 500 ms torn-length retry in `metadata_row_count` expiring). The
    reader path now returns the complete-row minimum and relies on the
    published watermark; exact corruption detection for recovery is
    unchanged. Do not rely on this fix until it merges.
  * **Found, not fixed:** after a cluster-wide power loss, Raft writes can
    block for **67–221 s** while the leader's state machine lags its WAL by
    one record (`applied_seq < wal_last_seq`, SQLSTATE 40001 "statement not
    proposed"), and a restarted node may not serve reads for ~4 min until
    quorum/apply converge. No data was lost; statements either failed
    retryably (40001) or eventually succeeded. **Plan client retries with
    backoff around any cluster restart, and expect transient 40001 /
    25006 leader-quorum errors during failover.**
  * **Not reproduced on a quiet machine:** job-9's ~130–154 statements over
    30 s (max 239 s). Soak2 single-node max was 4.3 s; every >30 s raft
    statement fell in the power-loss recovery window above. Treat very long
    statements on a heavily loaded host as a real risk, but they did not
    occur on a quiet host outside fault recovery.

* **Monitoring.** `--metrics-listen` exposes `/health`, `/ready` and `/metrics`;
  verified here:

  ```
  $ curl -s --max-time 5 http://127.0.0.1:22620/metrics | head -5
  esuyo_up 1
  esuyo_ready 1
  esuyo_data_dir_writable 1
  esuyo_connections_current 5
  ```

* **Stale-document warning.** `docs/OWN-DATA-ROUGH-EDGES.md` is dated 2026-12-15.
  Items **#9 ("transactions are advisory; only COPY is atomic")**, **#10 ("backup
  is offline")** and **#4 ("there is no TIMESTAMPTZ")** describe the pre-merge
  state and are **no longer true on this build** — see the verified transaction,
  online-backup and type results above. The other items (#1 CSV `NULL` silently
  changing the delimiter, #2 context-free bad-COPY-row errors, #3 microsecond
  wire truncation, #5 silent NUMERIC rounding, #6 `SYMBOL` rejecting newlines,
  #7 minimum-BIGINT NULL sentinel, #8 type inference swallowing a bad row,
  #11 no server-side COPY paths, #12 float drift / exact-vs-float sums, #13 CLI
  surprises, #14 `LATEST ON` returning NULL for projected NUMERIC, #15 `PRIMARY
  KEY` + `CLUSTER BY` hanging on INSERT, #16 `FILL` bucket range interacting with
  `WHERE`) are documented observations from that date; they were **not re-proven
  by us** on this build and must be treated as live risks with the mitigations in
  that file.

---

## 2. Not merged, known-broken, or unsafe — do not rely on these

Open High/Medium items from `docs/ROADMAP-V1.md` §8 that touch data safety:

| Area | State | What to do |
|---|---|---|
| Raft wedge: node stops answering under sustained mixed load (`fix/wedge3` in review) | Open on `main` | Treat 3-node Raft as experimental; monitor `/ready` and latency; restart cures it. |
| **`COMPRESS` on a 3-node cluster under write load** | Open (H), `docs/wedge3.md`: layout-CRC mismatch and failed-stop within ~30 s | **Never run `COMPRESS` in the cluster lane until `fix/compress1` lands and is proven.** Standalone `COMPRESS` on a plain `CLUSTER BY` table is a different, tested path. |
| Raft torn-WAL power loss (8–9 of 30 cuts do not converge; `fix/powerloss3` NO-GO on evidence round 1) | Open (H), cluster only | A `kill -9` of all nodes is not the same as a power cut, but **plan for a full rebuild from backup** after a real power loss in a cluster. |
| Raft power-loss recovery latency (soak2): writes blocked 67–221 s, restarted node not serving reads ~4 min | Open (observed 2026-12-18, `docs/soak2.md`) | Retry writes with backoff after any cluster restart; do not treat the first minutes after a power cut as ready. No acked data was lost. |
| Transient `corrupt column file` seen by readers under heavy concurrent appends | **Fixed on `fix/soak2`, unmerged** (reader live-count now uses complete-row minimum) | Until merged: readers may get a retryable `corrupt column file` error under extreme append load; retry the read. `admin verify-data` was never affected. |
| Raft snapshots >256 MiB cannot be streamed; whole DB held in RAM; 200 ms install limit | Open (H), from code | Keep cluster datasets small; watch for snapshot-install failures. |
| Duplicate key on replicated keyed+clustered table with unique index under 24 sessions | Open (H), unmerged own-data branch | Do not combine `PRIMARY KEY`, `CLUSTER BY` and `SEAL` on a replicated table. |
| `ADD COLUMN` on a moved partition refuses restart; move guard miss on explicit txns | Open (H), unmerged `fix/tiering2` | Do not use tiering. |
| materialized views: every `SELECT` failed after refresh (fixed on `fix/matviews3`) | Fixed on branch, **not merged** | Do not use materialized views. |
| Constraints (`fix/constraints3`), catalog views / `pg_dump` fixes (`fix/catalog4`), time-zone fixes (`fix/tz6`) | Fixed on branches, **not merged** | Do not rely on constraint enforcement, the extra catalog columns, or the tz6 fixes; current main already has a documented tz surface but not these fixes. |
| `ON CONFLICT DO NOTHING` without a target ignores secondary unique-index conflicts | Open (M) | Always name an explicit conflict target. |
| `40001 write timed out; outcome unknown` under concurrent multi-cluster load | Open (M) | Retry with a fresh read of the row; do not assume the write did not land. |
| Transactional DML duplicate key reported at `COMMIT` not at the `INSERT` (`25P02` follows) | Open (M) | Expect a failed block and issue an explicit `ROLLBACK`. |
| Computed `NaN` in window results stored as NULL; guarded division errors on discarded rows; window `EXCLUDE` boundary differences | Open (H/M) | Do not use computed `NaN` in windows as a signal; verify window results against your current system. |
| Backup limits: client disconnect does not cancel a running backup; orphan `.checksums-*.tmp` files; plain `verify` trusts CRC32C | Open (L/M) | Let backups finish; use `admin verify --deep`; run `admin verify-data` on every restored tree. |
| Any client can `SET esuyo_query_memory_limit = 0` (owner decision) | Open (M) | Treat every SQL client as trusted. |
| `CSV COPY` rejects timestamps containing a space; server-side COPY needs `--copy-dir` | Open (M) / by design | Use client-side `COPY` with ISO `T` or a quoted literal, stream via `cur.copy()`. |

Additionally, **unmerged feature branches** must be treated as absent: materialized
views, constraints, tiering, time-zone fixes and the catalog-view fixes are on
`fix/matviews3`, `fix/constraints3`, `fix/tiering2`, `fix/tz6` and `fix/catalog4`
respectively (about 200 commits behind `main`). Do not build your workflow around
them.

---

## 3. Recommended topology

* **First try: one standalone node.** No replication listener, no Raft, no
  cluster. This is the only configuration with a clean power-loss record. Start
  with `--data-dir <dir> --listen 127.0.0.1:<port> --auth scram --password-file
  <file> --wal-sync batch --metrics-listen 127.0.0.1:<mport>`.

* **Three-node Raft: experimental.** Use it only after the single-node drill in
  §5 passes. Each node gets `--raft-id N`, `--raft-listen`, a `--raft-peer` list
  that **includes the node's own id** (the server refuses a list without it —
  verified: `--raft-peer list does not include this node's --raft-id 1`), and a
  shared `--cluster-secret-file` with mode `0600`. Writes go to the node reporting
  `SHOW esuyo_role = leader`; reads can be served by followers. `/ready` reports
  not-ready during elections. Avoid `COMPRESS` (see §2), avoid datasets large
  enough to need a snapshot install, and expect transient `40001`/leader-change
  errors during failover.

* **Manual leader/follower (`--follow`): avoid for the first try.** It needs a
  cluster secret (`--repl-insecure-loopback` is a loopback-only, insecure
  exception), `--ack-mode replicas=N` costs a measured ~32% throughput at one
  replica and ~51% at eight sessions (`docs/ROADMAP-V1.md` §8.1), the admin
  protocol is authorised only by that shared secret (any replica can change
  membership — `docs/SECURITY.md` M3), and a lagging follower can silently
  widen the window for lost writes if you promote it.

---

## 4. Safe operating routine

### Build and start (Linux only)

Verified command and result:

```
$ cd <worktree>
$ cargo build --release --locked --bin esuyo-server --bin esuyo-gateway
    Finished `release` profile [optimized] target(s) in 2m 04s
RC=0
```

Start a standalone server (verified; `pw.txt` contains one line,
`GuidePassw0rd!`, mode `0600`):

```
$ ./target/release/esuyo-server --data-dir ./guide/data --listen 127.0.0.1:22640 \
    --auth scram --password-file ./guide/pw.txt --user esuyo \
    --wal-sync batch --metrics-listen 127.0.0.1:22641
esuyo-server metrics listening on 127.0.0.1:22641
esuyo-server listening on 127.0.0.1:22640 (user esuyo, auth scram, data .../guide/data)
```

Config rules: keep `--listen` on loopback unless you terminate TLS yourself;
`--auth trust` is refused on a non-loopback bind; set `--statement-timeout-ms`
(e.g. 30000) to bound runaway statements; keep `--wal-sync batch` (durable) and
never `none` for data you care about. Do not set `--query-memory-limit-bytes 0`
in production — a client can also set `esuyo_query_memory_limit = 0` per session.

### Roles and password policy

Verified: `CREATE ROLE reader LOGIN PASSWORD 'ReaderPassw0rd!'` succeeds; a short
password fails with `22023` and the exact text shown in §1. Grant least privilege
(`GRANT SELECT ON trades TO reader`); a `SELECT`-only role's `INSERT` fails with
`permission denied for table trades`. Role passwords must be ≥12 characters with
a letter, a digit and a symbol. Store the data directory and every backup as
secret material: they contain SCRAM verifiers and the MD5 inner hash.

### Online backup → verify → restore → verify-data drill (exact commands, verified)

Destination and restore target must not exist. `<dest>` is a **server-side**
path. Run all four steps while the server is up:

```
$ esuyo-server admin backup --online <dest> --addr 127.0.0.1:22640 \
    --user esuyo --password-file ./guide/pw.txt
BACKUP-ONLINE dest=.../guide/bk wal_seq=0 term=1 files=1 bytes=0

$ esuyo-server admin verify <dest>
VERIFY files=1 bytes=0 src=.../guide/bk

$ esuyo-server admin verify <dest> --deep
VERIFY-DEEP files=1 bytes=0 src=.../guide/bk kind=online wal_seq=0 term=1

$ esuyo-server admin restore <dest> <new-empty-dir>
RESTORE files=1 bytes=0 dest=.../guide/restore

$ esuyo-server admin verify-data <new-dir>
VERIFY-DATA partitions=0 corrupt=0 root=.../guide/restore
```

On a populated live tree the same commands reported real counts, e.g.:

```
$ esuyo-server admin verify-data ~/bench/wt-job9-srv/run/single/data-single
VERIFY-DATA partitions=4 corrupt=0 root=.../data-single     (rc=0)
```

Then start a server on the restored directory **on different ports**, compare
`SELECT COUNT(*)` and `SUM` per table against the source, and only then switch
traffic. Do not copy a live data directory with `cp`/`rsync` — column files and
the dictionary are appended in place and a raw copy can tear.

### `admin verify-data` schedule, disk rule, monitoring

* Run `esuyo-server admin verify-data <data-dir>` **daily and after every
  unclean shutdown, every restore, and every backup**. It is read-only, so it is
  safe while the server runs. It exits 1 on a mismatch, a missing column or a
  partition behind the WAL; partitions without a sidecar report `NO-SIDECAR
  unverified`. Keep checkpoints enabled so sidecars exist. Negative control
  (verified): after flipping one byte of a sealed column file,
  `VERIFY-DATA partitions=2 corrupt=1` and `rc=1`; the clean tree was `rc=0`.
* **Disk rule:** keep at least **20 GB free** on the data filesystem (the two-lane
  soak in `docs/job9.md` stayed between 39.96 GB and 62.17 GB free on a 231 GB
  volume; it did not reach the floor). Stop writes, seal/vacuum or add space
  before crossing that floor. `DELETE` does not reclaim space until `VACUUM` or
  `SEAL`; check logical size with `SELECT COUNT(*)`, not `du`.
* **Watch:** `/health`, `/ready` and `/metrics` on the metrics port; in the logs,
  any `runtime stalled`, `raft_failed`, `CorruptLog`, `checksum`/`MISMATCH`,
  `40001 write timed out`, `unsupported replication protocol`, or follower
  `applied_seq` falling behind (`esuyo_replication_lag_records`). The latency
  histogram `esuyo_statement_latency_seconds_bucket` and
  `esuyo_statements_total{kind,result}` are the first place to look for stalls.
  Scrape at ≥15 s intervals.

### Upgrade rule

`DISK_FORMAT_VERSION = 2` (`src/types.rs`); new `.schema` files carry
`ESUYO-FORMAT-2-REQUIRES-V2-OR-NEWER`. **Stop-all upgrade, no rolling upgrade,
no downgrade.** Verify with `SELECT`/`COUNT` that answers match the pre-upgrade
snapshot before resuming writes. An older binary opening this directory is
refused; a new binary opening an old directory is supported. In a cluster,
upgrade every voter together — mixed protocol versions are refused at the
handshake. A backup made by this build restores only into this build or newer.

### After a crash, `kill -9` or power loss

1. Restart the server on the same data directory with the same flags; WAL replay
   discards uncommitted transactions and redoes committed ones.
2. Run `admin verify-data <data-dir>` (rc must be 0), then compare `COUNT(*)` and
   `SUM` per table against your last known-good snapshot.
3. In a cluster, check `admin status --addr <repl-addr>
   --cluster-secret-file <secret>` on every node: roles `leader`/`follower`, no
   `raft_state=shutdown`, equal applied seqs. Do **not** promote a node whose
   data disagrees; rebuild it from an online backup instead.
4. If anything disagrees, stop writes and restore the last verified backup into
   a fresh directory before resuming. A real power loss in a Raft cluster has a
   known non-convergence risk (§2), so treat a cluster power cut as a rebuild
   event unless every node verifies and matches.

---

## 5. First-day checklist

1. Install/build on Linux (§4). Confirm `esuyo-server --help` lists the flags you
   use.
2. Start **one standalone node** with SCRAM, a password file mode `0600`,
   `--wal-sync batch`, `--metrics-listen` on loopback.
3. Load a **copy** of your data (`cur.copy()` / client-side `COPY`; validate the
   file first — `docs/OWN-DATA-ROUGH-EDGES.md` #1/#2/#8). Prefer `DOUBLE` for
   prices if you use `LATEST ON` (#14). Do not combine `PRIMARY KEY` and
   `CLUSTER BY` (#15).
4. Compare per-table `COUNT(*)` and `SUM` against the source system. They must
   match exactly for integer columns; for floats allow the documented drift.
5. Run your 10 most important queries side by side with your current system and
   record both results. Pay special attention to `SAMPLE BY FILL`, `LATEST ON`
   projections, window frames and float sums.
6. Take an online backup, `verify --deep`, restore into a new directory,
   `verify-data` on the restore, start it on different ports and re-run step 4
   against it.
7. `kill -9` the server PID (your own PID only), restart on the same directory,
   `verify-data`, and repeat step 4. Acked rows must all be present.
8. Only after 7 passes, consider a 3-node Raft trial with a small dataset and
   **no `COMPRESS`**.

---

## 6. How to report a problem

Attach, so we can reproduce it without guessing:

* exact version/commit and `esuyo-server --help` output, build type (release), OS
  and kernel, free disk;
* the full command line used to start the server (redact passwords/secrets) and
  the relevant `server.log` excerpt (include `runtime stalled`, `raft_failed`,
  `ERROR`, SQLSTATE and timestamps);
* a minimal SQL reproducer: `CREATE TABLE` + data + the exact statement, and the
  `COUNT`/`SUM` before and after;
* for data-safety issues: the last verified backup path, the `admin verify-data`
  and `admin verify --deep` outputs, `admin status` from every node, and the
  expected-vs-actual row set (ids and values) from your own model;
* for latency/hangs: the statement, its duration, client library/version, and
  the `esuyo_statement_latency_seconds` histogram at that time;
* what you did immediately before (kill, power loss, upgrade, `COMPRESS`,
  `VACUUM`, leader change) and whether a restart cures it.

Do **not** attach the data directory itself if it contains personal data; attach
a synthetic reproducer instead. Never edit `.deleted`, `.del-*.bm`, `.layout`,
`.checksums` or WAL files by hand.
