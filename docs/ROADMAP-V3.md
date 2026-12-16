# Version 3 roadmap

What comes after version 2. Version 1 is the finished, kdb+-capability
database with clustering (see `ROADMAP-V1.md`); version 2 is what version 1
deliberately leaves out (see `ROADMAP-V2.md`). Version 3 is about three
things that only matter once the first two are in daily use: **trust** (finance
audit and compliance), **scale** (more data than one machine group holds, more
tenants than one team), and **reach** (the database talks to the rest of the
data world, not only to PostgreSQL clients).

**Status of this file:** every item here is a **proposal**. The owner has not
chosen, ordered or accepted any of it. Nothing here is work owed to version 1
or version 2. Nothing here is scheduled until version 1 has shipped and the
owner has reordered version 2.

**Source** says where an item came from:

- **Proposal**: suggested by the leader for the owner to accept, change or drop.
- **Follows v2**: only makes sense after a named version 2 item exists.
- **Limit**: a known limitation recorded in this repository's documents.

## 1. Suggested order (the leader's recommendation)

| # | Theme | Why first |
|---|---|---|
| 1 | Time travel and bitemporal tables (section 2) | Financial users are asked "what did you know, and when?" by auditors and by backtests. Nothing in version 1 or 2 answers it, and it shapes the storage format, so it should be decided before the format is frozen for good. |
| 2 | Open data formats and object storage (section 5) | Arrow and Parquet in and out, and a cold tier on object storage, make the database usable next to everything else the owner's data lives in. It extends the version 2 tiering item. |
| 3 | Security and compliance (section 3) | Version 2 adds TLS and privileges. Row-level rules, an audit log and encryption at rest are what a regulated user asks for next. |
| 4 | Sharding and elastic clusters (section 4) | Version 1 and 2 clusters keep a full copy on every node. Sharding is the first step past one machine group's disk, but it is also the largest change; do it after the format questions above are settled. |
| 5 | Client ecosystem (section 6) | Drivers, connectors and dashboards turn a database into something people adopt. They depend on 2 (Arrow) for speed. |

## 2. Time travel and bitemporal data

| Item | Detail | Source |
|---|---|---|
| Query as of a past moment | `SELECT ... AS OF SYSTEM TIME t`: read the table as it was when the database held it at `t`. Needs retention of old row versions or the write-ahead log, bounded by a retention setting. | Proposal |
| Bitemporal tables | Two clocks per row: when it was true in the market (valid time) and when the database learned it (transaction time). Corrections add a new row version; they never overwrite history. | Proposal |
| Corporate actions and reference data history | Slowly changing reference tables (splits, symbol changes, instrument master) joined at the right point in time. Builds on the version 1 `ASOF JOIN`. | Proposal |
| Immutable retention (WORM) | A table or partition range that cannot be altered or deleted until a retention date, for record-keeping rules. Interacts with `DELETE` (a version 1 requirement): the rule must refuse it clearly. | Proposal |
| Lawful erasure | The opposite need: remove one client's rows everywhere, including backups and old versions, and prove it. Must be reconciled with the item above. | Proposal |

## 3. Security and compliance

| Item | Detail | Source |
|---|---|---|
| Row-level security | Per-user or per-role row filters, PostgreSQL style `CREATE POLICY`. Follows the version 2 privileges item. | Follows v2 |
| Audit log | An append-only log of who ran what, logins, failed logins, privilege changes, and administrative commands; tamper-evident (hash chain), shippable to an external store. | Proposal |
| Encryption at rest | Data directory, write-ahead log and backups. Key management through an external key store; key rotation without downtime. | Proposal |
| Single sign-on | OIDC or Kerberos login for roles, instead of passwords only. | Proposal |
| Secrets and certificate reload | Rotate passwords and TLS certificates without restarting a node. Follows the version 2 TLS item. | Follows v2 |

## 4. Scale and operations

| Item | Detail | Source |
|---|---|---|
| Sharding by symbol or time range | Several Raft groups, each owning part of the data; the gateway routes. Today every node holds every row. | Proposal |
| Elastic membership | Add or remove nodes while serving, with automatic rebalancing and bounded impact on writes. Follows the version 2 rolling-upgrade item. | Follows v2 |
| Distributed query execution | Partial aggregation on each shard, merge at the coordinator, `ASOF` and window joins across shards. Follows the version 2 fan-out item. | Follows v2 |
| Multi-region and disaster recovery | Asynchronous replication between regions, a promoted standby, and a rehearsed failover procedure with measured recovery time and data-loss window. | Proposal |
| Workload management | Per-user and per-tenant limits on memory, CPU and concurrent queries, query priorities, and cancellation of runaway queries. The version 1 memory limit is one global switch; this makes it a policy. | Proposal |
| Kubernetes operator | Deploy, upgrade, back up and scale a cluster from a declarative description. | Proposal |
| Observability | Metrics, traces and slow-query log in standard formats (Prometheus, OpenTelemetry), plus ready-made dashboards. | Proposal |

## 5. Open formats and object storage

| Item | Detail | Source |
|---|---|---|
| Parquet and Arrow import and export | `COPY` from and to Parquet; query results as Arrow record batches. | Proposal |
| Arrow Flight SQL | A fast columnar protocol next to the PostgreSQL wire protocol, for analysts using Python, R and notebooks. | Proposal |
| Cold tier on object storage | Old partitions moved to S3-compatible storage and queried in place, with local caching. Extends the version 2 hot, warm and cold tiers. | Follows v2 |
| Reading external tables | Query Parquet files in place without loading them (reference data, vendor files). | Proposal |
| Backup to object storage | The version 1 online backup writing straight to a bucket, with encryption and retention rules. | Proposal |

## 6. Client ecosystem

| Item | Detail | Source |
|---|---|---|
| Native drivers | Rust, Python (pandas and Polars friendly), Java and C++ clients that speak the fast protocol rather than the PostgreSQL one. | Proposal |
| Market data connectors | Kafka, and common feed formats, into a table with exactly-once semantics. | Proposal |
| Dashboards | A Grafana data source, notebooks examples, and a command-line query tool with history. | Proposal |
| Data tooling | dbt adapter and standard BI connectors; PostgreSQL clients already work through the wire protocol. | Proposal |

## 7. Query engine and finance functions

| Item | Detail | Source |
|---|---|---|
| Cost-based optimiser | Statistics-driven join order and index choice. Today plans follow fixed rules. | Proposal |
| Faster execution | Wider use of SIMD, and compiled expressions for hot filters and aggregates; measured against the version 1 speed table. | Proposal |
| Incremental materialised views | Views that update as rows arrive rather than refreshing. Builds on the version 1 materialised-view branch. | Proposal |
| Approximate aggregates | Quantiles, distinct counts and top-k with bounded error, for very large windows. | Proposal |
| Finance function library | Order-book reconstruction, VWAP and TWAP helpers, trading-calendar functions, bar generation, volatility and risk building blocks. | Proposal |
| Backtesting support | Replay a past period through a query at a chosen speed, using time travel from section 2. | Proposal |

## 8. Platforms and project health

| Item | Detail | Source |
|---|---|---|
| Windows and macOS | Version 2 lists them; version 3 adds them to the supported matrix if version 2 has only reached "builds". | Follows v2 |
| ARM tuning | Performance work for ARM servers, not only "it compiles". | Proposal |
| Compatibility promise | A written rule for what stays stable between releases: on-disk format, write-ahead log, wire behaviour, SQL, and how long old formats are read. | Proposal |
| Independent correctness testing | An outside distributed-systems test campaign (Jepsen-style) on the cluster, published with the results. | Proposal |
| Conformance suite in continuous integration | The PostgreSQL differential harnesses run on every merge, with the file-size check from the version 1 split. | Proposal |
| Public documentation site | User guide, reference, migration guide for people arriving from other time-series databases. | Proposal |

## Not planned

The q language and q's network protocol, as in `ROADMAP-V2.md`. The interface
stays PostgreSQL SQL and the PostgreSQL wire protocol, with Arrow Flight SQL
as the one proposed addition.

## Questions for the owner

1. Is time travel (section 2) wanted at all, and should it start before the
   on-disk format is frozen? This is the item that is hardest to add late.
2. Is the first target user one regulated firm (compliance first) or many
   small teams (ecosystem first)? The order of sections 3 and 6 depends on it.
3. Is sharding (section 4) in scope, or is a bigger single cluster enough?

Things beyond version 3 are proposed in `ROADMAP-V4.md`.
