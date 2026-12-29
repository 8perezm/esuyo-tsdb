# SAFE-USE: trying esuyo-tsdb with your own financial data

This guide is for an informed owner who wants to load real data into
this version of esuyo-tsdb, query it, back it up and trust the answers. It is deliberately
honest about what is and is not proven. Where a behaviour is documented
but not proven, it says so.

**Scope.** v1 is **Linux only**. Windows and macOS are not supported. TLS is out of
scope: the server answers `SSLRequest`/`GSSENCRequest` with `N`, so use SCRAM and an
encrypted transport you provide yourself, or keep the listener on loopback.

Placeholder convention for this guide: `<name>` marks a value you
substitute before running a command. Blocks fitted with the `template`
fence label are templates; every other command block runs as-is with
the values shown. The runnable examples in §1 use `psql` against a
standalone server on `127.0.0.1:5432` started as in
[GETTING-STARTED.md](GETTING-STARTED.md) §2 (user `esuyo`, password
`change-me`).

For the full SQL surface see [USER-GUIDE.md](USER-GUIDE.md); for upgrades
see [UPGRADING.md](UPGRADING.md) and for backup/restore and monitoring see
[OPERATIONS.md](OPERATIONS.md).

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

  First create the small example tables used below:

  ```sql
  CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG);
  INSERT INTO trades VALUES
    ('2026-12-11 09:30:00','AAPL',100.0,10),
    ('2026-12-11 09:31:00','AAPL',101.0,20),
    ('2026-12-11 09:32:00','AAPL',102.0,30),
    ('2026-12-11 10:05:00','AAPL',110.0,60),
    ('2026-12-11 09:30:00','MSFT',200.0,5);
  CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE, ask DOUBLE, bsz LONG, asz LONG);
  INSERT INTO quotes VALUES
    ('2026-12-11 09:29:00','AAPL',100.0,101.0,100,100),
    ('2026-12-11 09:29:00','MSFT',199.0,201.0,100,100);
  ```

  Then run these `psql` commands:

  ```sh
  export PGPASSWORD=change-me
  psql -X -h 127.0.0.1 -p 5432 -U esuyo -d esuyo -c "SHOW esuyo_role"
  psql -X -h 127.0.0.1 -p 5432 -U esuyo -d esuyo -c "SELECT version()"
  psql -X -h 127.0.0.1 -p 5432 -U esuyo -d esuyo -c "SELECT sym, COUNT(*), SUM(qty) FROM trades GROUP BY sym ORDER BY sym"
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

  ```sh
  psql -X -h 127.0.0.1 -p 5432 -U esuyo -d esuyo <<'SQL'
  SELECT sym, COUNT(*), SUM(qty) FROM trades GROUP BY sym ORDER BY sym;
  BEGIN;
  INSERT INTO trades VALUES ('2026-12-11 09:33:00','AAPL',103.0,30);
  UPDATE trades SET qty = qty + 1 WHERE sym = 'MSFT';
  ROLLBACK;
  SELECT sym, COUNT(*), SUM(qty) FROM trades GROUP BY sym ORDER BY sym;
  BEGIN;
  INSERT INTO trades VALUES ('2026-12-11 09:33:00','AAPL',103.0,30);
  COMMIT;
  SELECT sym, COUNT(*), SUM(qty) FROM trades GROUP BY sym ORDER BY sym;
SQL
  ```

  The `SELECT` after `ROLLBACK` shows `AAPL | 4 | 120` and `MSFT | 1 | 5`
  again; after `COMMIT` it shows `AAPL | 5 | 150` and `MSFT | 1 | 5`.

  Isolation is **read committed** (`SHOW transaction_isolation` → `read
  committed`). DDL (`CREATE`/`DROP`/`ALTER`/`SEAL`/`COMPRESS`/`VACUUM`) inside a
  block runs immediately with a warning and is **not** covered by `ROLLBACK`.

* **Roles and password policy.** Verified:

  ```sh
  psql -X -v ON_ERROR_STOP=0 -h 127.0.0.1 -p 5432 -U esuyo -d esuyo <<'SQL'
  CREATE ROLE weak LOGIN PASSWORD 'short';
  CREATE ROLE reader LOGIN PASSWORD 'ReaderPassw0rd!';
  GRANT SELECT ON trades TO reader;
SQL
  PGPASSWORD='ReaderPassw0rd!' psql -X -v ON_ERROR_STOP=0 -h 127.0.0.1 -p 5432 -U reader -d esuyo -c "SELECT count(*) FROM trades"
  PGPASSWORD='ReaderPassw0rd!' psql -X -v ON_ERROR_STOP=0 -h 127.0.0.1 -p 5432 -U reader -d esuyo -c "INSERT INTO trades VALUES ('2026-12-11 09:34:00','AAPL',104.0,1)" || true  # expected: permission denied for table trades
  ```

* **Online backup, verify and restore.** Verified end to end (see §4 for the exact
  commands), including `verify --deep` and `verify-data` on the restored tree.
  `admin status` works against a Raft node's replication port (real output in §4).

* **Durability.** `--wal-sync batch` (the default) is the durable
  setting: an append returns only once synced, as with `always`.
  `--ack-mode local` acks after the leader's append; `replicas=N`
  additionally waits for N replicas. Do the kill-and-restart drill
  in §5 on your own data before trusting a deployment — **cluster
  mode with the unresolved items in §2 is still experimental**.

* **Library-mode durability (Rust embedding, no server, no WAL).**
  The two library surfaces differ, and both contracts are
  explicit:
  * *SQL engine* (`Engine::open` on disk): by default
    (`EngineOptions::sync_on_commit = true`) every autocommit
    write statement and every explicit `COMMIT` fsyncs the
    symbol dictionary and column files **before** returning, so
    an acknowledged write survives a power loss — measured
    effect: 200/200 acknowledged rows survive a simulated power
    cut (an unsynced write of the same rows loses 200/200). The
    price is one fsync set per statement; batch rows into
    multi-row `INSERT`s to amortize it. To sync at your own
    checkpoints instead, set `sync_on_commit: false` and call
    `engine.sync()` at each durability point; writes between
    syncs may then be lost or torn (torn tails reconcile by
    length on reopen) exactly as `Table::append`-only usage
    below. Server mode is unaffected: a WAL is always attached
    there and its sync policy governs acks.
  * *Direct table API* (`Table::append`): an append alone does
    **not** fsync column files. Call `table.sync()` (alias of
    `table.flush()`) after appends whose survival matters.
  * Example (engine, batched durability):

    ```rust
    let engine = Engine::open_with_options(root, EngineOptions {
        sync_on_commit: false,
        ..EngineOptions::default()
    })?;
    engine.execute("INSERT INTO t VALUES (?, ?)")?; // acked, not yet durable
    engine.sync()?;                                  // durable from here
    ```

* **`INSERT … SELECT` racing DDL.** An autocommit
  `INSERT … SELECT` serializes against DDL on its **target**
  table (the insert takes a `RowExclusiveLock`; `DROP`/`ALTER`/
  `RENAME`/`TRUNCATE` take ACCESS EXCLUSIVE and wait), as in
  PostgreSQL: the rows land in the pre-DDL table and the DDL
  applies afterwards. If the DDL won the race before the insert
  started, the insert fails with SQLSTATE `40001` instead of
  silently retargeting a replacement table; check the current
  schema before retrying. DDL on a **source** table is not
  blocked — the statement reads its pre-DDL snapshot, the same
  result as running entirely before that DDL.

* **Cluster power-loss behaviour.** Measured on this build with a
  3-node cluster holding ~0.5–1M rows (~10k WAL records) on an SSD
  host: a restarted node typically listens again within a few seconds
  (medians of ~1.5–5 s over 10 restart cycles per scenario under
  host load) and the first write is accepted a few seconds after the
  restart starts when the leader was the node restarted (medians up
  to ~7 s, includes leader re-election); restarting a follower does
  not block writes, which the leader keeps serving. Stale
  persisted checkpoints and torn WAL/state tails recovered in the
  same range in tests. Your numbers will vary with dataset and WAL
  tail size, host load, and how much apply catch-up is owed — run
  your own drill instead of treating these as a bound:
  * After a cluster-wide power loss, writes can block or fail
    retryably (SQLSTATE `40001`, "leader state machine lagging")
    while the leader's state machine catches up with its WAL, and a
    restarted node may not serve reads until quorum and apply
    converge. A `40001` here means the write was **not** proposed
    and did not land — retry it. If the session sets
    `statement_timeout` (or the client sends a cancel request), a
    write waiting for apply catch-up instead fails at the client's
    own deadline with SQLSTATE `57014` — likewise not proposed, so
    retrying is safe; with no statement timeout the server-side
    bound is unchanged. **Plan client retries with backoff
    for at least a minute around any cluster restart (longer after
    a real power loss with a large WAL tail), and expect transient
    `40001` / `25006` leader-quorum errors during failover.**
  * Under heavy concurrent append load a read can fail transiently;
    retry it. `admin verify-data` is the check to trust for the
    on-disk state.
  * Treat very long statements under heavy load or during fault
    recovery as a risk to plan for, not as a bound.

* **Monitoring.** `--metrics-listen` exposes `/health`, `/ready` and `/metrics`;
  verified here:

  ```text
  $ curl -s --max-time 5 http://127.0.0.1:22641/metrics | head -5
  esuyo_up 1
  esuyo_ready 1
  esuyo_data_dir_writable 1
  esuyo_connections_current 5
  ```

* **CSV loading traps.** When loading your own CSV, watch for: CSV `NULL`
  silently changing the delimiter, context-free bad-COPY-row errors,
  microsecond wire truncation of timestamps, silent `NUMERIC` rounding,
  `SYMBOL` rejecting NUL bytes, the minimum-BIGINT NULL sentinel, type
  inference swallowing a bad row, float drift in `DOUBLE` aggregates,
  and `FILL` bucket ranges interacting with `WHERE`. Server-side
  `COPY` file paths work only behind `--copy-dir` and only from
  superuser sessions; otherwise stream
  from the client. See [LOADING-CSV.md](LOADING-CSV.md) for the
  details and the loader mitigations. Note that transaction, online-backup
  and timestamp-type behaviour is as described in §1 of this guide.

---

## 2. Known limitations — do not rely on these

The following known limitations touch data safety:

| Area | State | What to do |
|---|---|---|
| Raft wedge: node stops answering under sustained mixed load | Open | Treat 3-node Raft as experimental; monitor `/ready` and latency; restart cures it. |
| **`COMPRESS` on a 3-node cluster under write load** | Open: layout-CRC mismatch and failed-stop within ~30 s | **Never run `COMPRESS` in the cluster lane.** Standalone `COMPRESS` on a plain `CLUSTER BY` table is a different, tested path. |
| Raft torn-WAL power loss may not converge on some nodes | Open, cluster only | A `kill -9` of all nodes is not the same as a power cut, but **plan for a full rebuild from backup** after a real power loss in a cluster. |
| Raft power-loss recovery latency: writes can block while apply catches up, and a restarted node may not serve reads until quorum converges | Open | Measured restart-to-first-write is typically a few seconds at ~10k-WAL-record scale (see §1), but retry writes with backoff for at least a minute after any cluster restart; do not treat the first minutes after a real power cut as ready. |
| Transient read errors under heavy concurrent appends | Open | A read may fail transiently under extreme append load; retry the read. `admin verify-data` is not affected. |
| Raft snapshot installs can fail on very large or slow transfers | Open | Keep cluster datasets modest; watch for snapshot-install failures in the logs. Snapshot transfer itself is chunked and streamed. |
| Duplicate key on replicated keyed+clustered table with a unique index under many sessions | Open | Verify unique-index behaviour on replicated `PRIMARY KEY` + `CLUSTER BY` tables with your own workload before relying on it. |
| `ADD COLUMN` on a moved partition refuses restart; move guard miss on explicit txns | Open | Do not use tiering. |
| Materialized views | Not supported | Do not use materialized views (`CREATE MATERIALIZED VIEW` is refused). |
| Constraints | Supported (see [USER-GUIDE.md](USER-GUIDE.md)) | `NOT NULL`, `CHECK`, primary/unique/foreign keys are enforced; check the guide for the exact surface and limits rather than assuming full PostgreSQL parity. |
| `ON CONFLICT DO NOTHING` without a target ignores secondary unique-index conflicts | Open (M) | Always name an explicit conflict target. |
| Write timeouts with unknown outcome under concurrent multi-cluster load: Raft surfaces `40001` (`outcome unknown: write timed out after …; outcome unknown — it may or may not have committed; re-read the linearizable count before retrying`); manual `--ack-mode replicas=N` surfaces `XX000` (`ack-mode replicas=<n> timeout after …ms waiting for seq …; the record is logged and applied locally …`) | Open (M) | Treat the outcome as unknown: re-read the effect (count / key lookup, or the linearizable count in Raft) before retrying anything, and never blindly re-run an `INSERT`/`COPY` — a re-executed statement is a new record and duplicates rows that landed. Prefer an idempotent statement (`INSERT … ON CONFLICT (key) DO NOTHING`, target named explicitly). |
| Transactional DML duplicate key reported at `COMMIT` not at the `INSERT` (`25P02` follows) | Open (M) | Expect a failed block and issue an explicit `ROLLBACK`. |
| Guarded division errors on discarded rows; window `EXCLUDE` boundary differences | Open (M) | Verify window `EXCLUDE` results against your current system on boundary shapes. (A *computed* `NaN` in a standard or moving-aggregate window result stays `NaN`; the extension windows `prds`, `differ` and `mmed` keep their documented NaN rules, and a `NaN` stored in a table column reads back as NULL — see USER-GUIDE.) |
| Backup limits: client disconnect does not cancel a running backup; orphan `.checksums-*.tmp` files; plain `verify` trusts CRC32C | Open (L/M) | Let backups finish; use `admin verify --deep`; run `admin verify-data` on every restored tree. |
| Per-session `SET esuyo_query_memory_limit` | Bounded | Non-superuser sessions can only lower an operator-set limit (or reset it to the operator value); raising it or setting `0` requires a superuser session (`42501`). Treat superuser SQL clients as fully trusted. |
| Server-side `COPY` needs `--copy-dir` and a superuser session | By design | Either run the server with `--copy-dir` pointing at the directory holding your files and connect as superuser (table privileges alone never reach a server file; `42501` otherwise), or stream via client-side `COPY` (`cur.copy()`). Timestamps with a space (`2026-12-11 09:30:00`) are accepted in CSV where the format allows them; validate a sample load first. |

Additionally, materialized views and tiering are not part of this
build. Do not build your workflow around them. Constraints are
supported — see the constraints section of
[USER-GUIDE.md](USER-GUIDE.md) for what is and is not enforced.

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
  exception), `--ack-mode replicas=N` costs throughput (every ack waits
  for replicas), the admin
  protocol is authorised only by that shared secret (any replica can change
  membership), and a lagging follower can silently
  widen the window for lost writes if you promote it.

---

## 4. Safe operating routine

### Build and start (Linux only)

Verified command and result:

```
$ cargo build --release --locked --bin esuyo-server --bin esuyo-gateway
    Finished `release` profile [optimized] target(s)
RC=0
```

Start a standalone server (the password file holds one line,
`GuidePassw0rd!`, mode `0600`):

```sh
mkdir -p ./guide
printf '%s\n' 'GuidePassw0rd!' > ./guide/pw.txt
chmod 600 ./guide/pw.txt
nohup ./target/release/esuyo-server --data-dir ./guide/data --listen 127.0.0.1:22640 \
    --auth scram --password-file ./guide/pw.txt --user esuyo \
    --wal-sync batch --metrics-listen 127.0.0.1:22641 \
    > ./guide/server.log 2>&1 < /dev/null &
echo $! > ./guide/server.pid
sleep 1
curl -s --max-time 5 http://127.0.0.1:22641/health
```

Config rules: keep `--listen` on loopback unless you terminate TLS yourself;
`--auth trust` is refused on a non-loopback bind; set `--statement-timeout-ms`
(e.g. 30000) to bound runaway statements; keep `--wal-sync batch` (durable) and
never `none` for data you care about. Do not set `--query-memory-limit-bytes 0`
in production — `0` removes the per-statement guard entirely, and a superuser
session can also disable it per session with `esuyo_query_memory_limit = 0`.

### Roles and password policy

Verified: `CREATE ROLE reader LOGIN PASSWORD 'ReaderPassw0rd!'` succeeds; a short
password fails with `22023` and the exact text shown in §1. Grant least privilege
(`GRANT SELECT ON trades TO reader`); a `SELECT`-only role's `INSERT` fails with
`permission denied for table trades`. Role passwords must be ≥12 characters with
a letter, a digit and a symbol. Store the data directory and every backup as
secret material: they contain SCRAM verifiers and the MD5 inner hash.

### Online backup → verify → restore → verify-data drill (exact commands, verified)

Destination and restore target must not exist or be empty. `./guide/bk`
is a **server-side** path. Run all five steps while the server above is up:

```sh
./target/release/esuyo-server admin backup --online ./guide/bk --addr 127.0.0.1:22640 \
    --user esuyo --password-file ./guide/pw.txt
./target/release/esuyo-server admin verify ./guide/bk
./target/release/esuyo-server admin verify ./guide/bk --deep
./target/release/esuyo-server admin restore ./guide/bk ./guide/restore
./target/release/esuyo-server admin verify-data ./guide/restore
```

On the empty example tree above `verify-data` prints
`VERIFY-DATA partitions=0 corrupt=0 unprotected=0 root=./guide/restore`;
on a populated live tree the same command
(`./target/release/esuyo-server admin verify-data ./guide/data`) reports
that tree's real partition count with `corrupt=0`.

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
* **Disk rule:** keep at least **20 GB free** on the data filesystem.
  Stop writes, seal/vacuum or add space before crossing that floor.
  `DELETE` does not reclaim space until `VACUUM` or `SEAL`; check
  logical size with `SELECT COUNT(*)`, not `du`.
* **Watch:** `/health`, `/ready` and `/metrics` on the metrics port; in the logs
  (each line starts with a UTC timestamp; search by the message text as before),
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
   file first — see [LOADING-CSV.md](LOADING-CSV.md)). Validate a
   sample of your `LATEST ON` and `PRIMARY KEY` + `CLUSTER BY`
   queries against your source system before loading everything.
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
