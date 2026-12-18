# Documentation

Everything in this folder is written for **end users** of esuyo-tsdb:
how to install, configure, operate, secure, upgrade and back up the
application, and how to use its SQL and wire protocol. Development
material (roadmaps, design notes, job reports, reviews and benchmarks of
our own work) is not kept here.

## Read in this order

1. [USER-GUIDE.md](USER-GUIDE.md) — start here: install, run, connect
   (psql, psycopg, JDBC), load data, and every query feature including
   the time-series extensions. The Limits section at the end lists what
   differs from PostgreSQL.
2. [GETTING-STARTED.md](GETTING-STARTED.md) — the shortest path from a
   CSV on your disk to real queries, with a runnable 10M-row example in
   [`examples/`](../examples/).
3. [LOADING-CSV.md](LOADING-CSV.md) — traps and limits when loading your
   own CSV (COPY defaults, timestamp precision, inference, and a few
   query surprises).
4. [SAFE-USE.md](SAFE-USE.md) — what is supported, what is not, the
   recommended topology, and a first-day checklist for real data.
5. [MIGRATING-FROM-KDB.md](MIGRATING-FROM-KDB.md) and
   [KDB-PARITY.md](KDB-PARITY.md) — if you think in q: how familiar tasks
   map to SQL here, and a capability-by-capability parity statement
   (what works, what does not).
6. [EXAMPLES-FINANCE.md](EXAMPLES-FINANCE.md) — 30 verified finance
   queries (VWAP, bars, as-of and window joins) you can adapt.

## Operate and secure

- [OPERATIONS.md](OPERATIONS.md) — runbook: health/metrics endpoints,
  online and offline backup/restore, and upgrade rules.
- [SECURITY model in USER-GUIDE.md](USER-GUIDE.md) — authentication
  (SCRAM by default), roles and privileges. Note that TLS is not
  provided by the server itself; keep listeners on loopback or supply
  your own encrypted transport (see [SAFE-USE.md](SAFE-USE.md)).
- [UPGRADING.md](UPGRADING.md) — stop-all upgrades and mixed-version
  guards: every node sharing data must run the same build.
- [MEMORY.md](MEMORY.md) — memory limits for large queries and how to
  configure them.

## Reference

- [PROTOCOL.md](PROTOCOL.md) — the PostgreSQL wire protocol surface,
  server flags, and type mapping.
- [CLUSTERING.md](CLUSTERING.md) — `CLUSTER BY` (symbol-clustered
  partitions), sealing, and how per-symbol queries seek into a slice.
- [REPLICATION.md](REPLICATION.md) — manual leader/replica replication
  and the write-ahead log.
- [RAFT.md](RAFT.md) — Raft mode: automatic leader election, membership
  changes, snapshots, and known limitations.
- [GATEWAY.md](GATEWAY.md) — the `esuyo-gateway` PostgreSQL read/write
  proxy: routing, consistency modes, and failover.
