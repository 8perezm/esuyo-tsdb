# Version 4 roadmap

What comes after version 3. Version 1 is the finished, kdb+-capability
database with clustering (`ROADMAP-V1.md`). Version 2 is what version 1
deliberately leaves out (`ROADMAP-V2.md`). Version 3 makes it trustworthy,
scalable and connected (`ROADMAP-V3.md`). Version 4 assumes all three are done
and asks a different question: **what would make the database need less human
attention, and let it do things a plain database cannot?**

Its four themes are **autonomy** (it tunes and heals itself), **intelligence**
(analysis that today happens outside the database happens inside it),
**extensibility** (other people can add to it safely) and **extreme latency
and reach** (from the trading floor to a laptop in the field).

**Status of this file:** every item is a **proposal**, and it is the furthest
from being real. Nothing here is decided, ordered or scheduled. Version 3 is
itself only proposed. The file exists so the owner can see where the road could
lead and so that version 1 to 3 design choices avoid closing doors (the
section "Doors to keep open now" says which).

**Source** says where an item came from:

- **Proposal**: suggested by the leader for the owner to accept, change or drop.
- **Follows v3**: only makes sense after a named version 3 item exists.
- **Limit**: a known limitation recorded in this repository's documents.

## 1. Suggested order (the leader's recommendation)

| # | Theme | Why first |
|---|---|---|
| 1 | Self-managing storage and queries (section 2) | After version 3 the database has many knobs (tiers, shards, retention, indexes, limits). Nobody should need to tune them by hand. It also reduces the support burden of everything else. |
| 2 | Extensions and user-defined code (section 4) | A safe plug-in boundary lets the owner and outsiders add finance functions and feed handlers without touching the core, and it keeps the core small. |
| 3 | Pattern and event processing (section 5) | Finance users ask for "find me this sequence of events". It builds on live subscriptions and incremental views from versions 2 and 3. |
| 4 | In-database analysis (section 3) | Forecasting, anomaly detection and vector search remove round trips to other tools. Valuable, but easiest to get wrong, so it comes after the platform is stable. |
| 5 | Low latency and edge deployment (section 6) | Only worth it if the owner's workload needs it; it is the most specialised and the most hardware dependent. |

## 2. Autonomy

| Item | Detail | Source |
|---|---|---|
| Automatic indexing and layout | Watch the real query mix, then suggest or build the indexes, cluster columns and sort orders that would have helped, and drop the ones nobody uses. Always reversible; starts as "advisor" and becomes "automatic" only after it has proved itself. | Proposal |
| Adaptive compression and tiering | Choose a compression method and a storage tier per partition from observed access, instead of fixed rules and a manual policy. Follows the version 3 object-storage tier. | Follows v3 |
| Self-balancing shards | Move hot ranges between shards and split or merge shards automatically with bounded impact on writes. Follows the version 3 sharding item. | Follows v3 |
| Self-healing | A node that detects its own corruption (checksum mismatch, torn file) quarantines the damaged piece, refetches it from a healthy replica, verifies it, and reports. Builds on the version 1 checksums and verification. | Proposal |
| Capacity forecasting | Predict disk, memory and ingest headroom from history and warn before the limit, with a plain-language suggestion. | Proposal |
| Query advice | Explain, in words, why a query is slow and what would fix it, with the estimated saving. Builds on the version 3 cost-based optimiser. | Follows v3 |
| Continuous verification | Background jobs that keep proving the database correct on the owner's own data: checksum sweeps, replica comparison, restore drills from the latest backup on a spare node. | Proposal |

## 3. Intelligence inside the database

| Item | Detail | Source |
|---|---|---|
| Vector columns and similarity search | A column type for embeddings and nearest-neighbour search, for finding similar price patterns, news items or documents. | Proposal |
| Forecasting and anomaly detection | SQL functions for seasonal forecasts, change points and outliers over a time range, with the model and its error stated in the result. | Proposal |
| Online statistics and regression | Rolling regressions, correlations and factor exposures over windows, without moving data out. Version 1 has aggregates and windows; the gaps are the multi-column ones. | Proposal |
| Natural-language questions | "Show me the average spread by hour for last week" turned into SQL, shown to the user for approval before it runs; never executed unseen. | Proposal |
| Feature store | Versioned, point-in-time-correct feature tables for model training, using version 3 time travel so that training data never sees the future. | Follows v3 |
| Model scoring in queries | Call a trained model from SQL for each row or window, with the model's version recorded in the result. | Proposal |

## 4. Extensibility

| Item | Detail | Source |
|---|---|---|
| Extension interface | A stable, versioned interface for adding functions, aggregates, types, index kinds and storage formats from separate packages, loaded without rebuilding the server. | Proposal |
| Sandboxed user code | User functions written in a safe language and run in a sandbox (WebAssembly is the likely candidate) with limits on time and memory and no ambient access to files or network. Version 2 adds SQL functions; this adds general code. | Follows v2 |
| Feed handler plug-ins | Market-data decoders (exchange binary formats, FIX) written as extensions, so they never touch the core. Builds on the version 3 connectors. | Follows v3 |
| Package registry | A signed catalogue of extensions with versions and compatibility checks. | Proposal |
| Stable embedding | The database as a library inside another program, with the same SQL, for research tools and tests. | Proposal |

## 5. Event and pattern processing

| Item | Detail | Source |
|---|---|---|
| Sequence pattern matching | SQL row-pattern recognition (`MATCH_RECOGNIZE`-style) to find sequences such as "three rising quotes then a trade above the ask". | Proposal |
| Continuous queries | A query that runs forever and writes its results to a table or pushes them to subscribers; the result is always current. Builds on the version 2 aggregate subscriptions and version 3 incremental views. | Follows v3 |
| Triggers and alerts | Run an action or send an alert when a condition becomes true, with delivery guarantees (at least once, with de-duplication keys). | Proposal |
| Event time and late data | Windows by the time an event happened, tolerate late and out-of-order arrivals with a stated watermark, and correct earlier results when late rows arrive. Builds on bitemporal tables. | Follows v3 |
| Exactly-once pipelines | A source to table to sink chain whose delivery is proven exactly-once under node failure. | Proposal |

## 6. Low latency and edge deployment

| Item | Detail | Source |
|---|---|---|
| Latency budget | Published, tested p50, p99 and p99.9 latencies for single-row insert, point lookup and the live feed, with a regression gate in continuous integration. | Proposal |
| Kernel-bypass and direct I/O | Optional fast paths for networking and storage on suitable hardware (user-space networking, direct NVMe, RDMA between cluster nodes). | Proposal |
| Hardware offload | GPU or vector hardware for large scans and aggregates, only where measurement shows a gain over the version 3 SIMD work. | Proposal |
| Edge nodes | A small node on a trading desk, a branch or a device that stores locally and syncs to the central cluster when connected, with defined conflict rules. | Proposal |
| Active-active regions | Writers in several regions at once, with conflict-free merging for the data types where it is safe (append-only market data) and a single owner per key for the rest. Follows the version 3 multi-region item. | Follows v3 |

## 7. Governance, sharing and assurance

| Item | Detail | Source |
|---|---|---|
| Data sharing | Give an outside party read access to chosen tables and time ranges, revocable, metered and audited, without copying the data. Follows the version 3 audit log and row-level rules. | Follows v3 |
| Regulatory reporting kits | Ready-made, tested queries and retention settings for common record-keeping and reporting rules, maintained as the rules change. | Proposal |
| Data lineage and quality | Track where every table came from, test its quality (gaps, duplicates, bad ticks), and show the result next to the data. | Proposal |
| Formal and simulation testing | Deterministic simulation of the whole cluster (network, disk and clock faults replayed from a seed) and a machine-checked model of the Raft and commit protocol. Version 1 already has chaos seeds and power-cut tests; this makes them systematic and exhaustive. | Proposal |
| Managed service mode | Multi-tenant, metered, automatically upgraded hosting of the database, if the owner ever wants to offer it. | Proposal |
| Certification | Independent security assessment and the compliance reports customers ask for. | Proposal |

## Doors to keep open now

Version 4 needs some choices to be made correctly during versions 1 to 3. The
cheap ones to remember today:

- **Keep on-disk formats versioned and readable**, with the compatibility
  promise from version 3. Self-healing, tiering and extensions all rely on the
  ability to read old formats.
- **Keep every query path observable.** Automatic indexing and query advice
  need counters per query shape. A small, always-on, low-cost query log is
  enough.
- **Keep the SQL planner separate from the executor** and keep operators small
  and testable. Extensions and hardware offload plug in there; the version 1
  file split (job 11) helps this.
- **Keep time and version metadata in every storage unit.** Time travel,
  event time and the feature store need to know when a row version was known.
- **Never add a feature that cannot be turned off.** Autonomy must always have
  a manual override and a record of what it changed.

## Not planned

The q language and q's network protocol, as in `ROADMAP-V2.md` and
`ROADMAP-V3.md`. Features that cannot be explained, undone or audited are not
proposed for automatic use: autonomous items start as advice, report what they
did, and can be switched off.

## Questions for the owner

1. Is "the database looks after itself" (section 2) a goal, or is a well
   documented set of knobs enough? It decides how much observability version 1
   and 2 should add now.
2. Do you want analysis inside the database (section 3), or do you prefer it
   to stay a fast, trustworthy store that other tools analyse?
3. Is extreme latency (section 6) relevant to your use at all? If not, the whole
   section can be dropped.
4. Is there any wish to offer the database as a hosted service? That changes
   the weight of sections 4 and 7.
