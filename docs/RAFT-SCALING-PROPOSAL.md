# Proposed: bounded voter core for large Raft clusters

> **Status: PROPOSED — not implemented.** This document describes a design
> only. No CLI flags, config fields, membership rules or behaviour described
> here exist in the build yet. It is a handoff spec for implementation, not
> documentation of current behaviour. For what the build actually does today,
> see [`RAFT.md`](RAFT.md).

## Goal

Allow a Raft cluster to grow from 3 to ~100 nodes without leader election or
write commits degrading as the node count rises. The current behaviour must
remain available unchanged as an option: operators choose between the
existing all-peers-vote arrangement and the new bounded-core arrangement.

This proposal is about **membership / election strategy only**. It does not
change consensus algorithms, the WAL, the apply path, the storage engine, or
add a third replication mode.

## Problem today

Every configured `--raft-peer` becomes a voter:

- `RaftConfig.peers` (`src/repl/raft.rs:529`) is parsed from the repeatable
  `--raft-peer` flag (`src/bin/esuyo-server.rs:290,579,726`) and every node
  lists all peers, including itself
  ([`RAFT.md`](RAFT.md#running-a-3-node-cluster--gateway), line 468).
- Bootstrap seeds `Membership::new(vec![voters], peers.clone())` with
  `voters = peers.keys()` (`src/repl/raft.rs:4992-4995`), and `initialize()`
  installs that same set on a pristine cluster.
- `admin add-node` adds a learner and then immediately promotes it to voter
  with `ChangeMembers::AddVoters` (`src/repl/raft.rs:4429-4456`).

Consequences as N grows:

- A write needs a majority of N voters (51 acks at N=100), and the leader
  must replicate to all N. Commit latency tracks N.
- Elections are O(N) in request/response traffic and timeouts must cover a
  larger fan-out.
- openraft 0.9.26 has no pre-vote ([`RAFT.md`](RAFT.md), line 311): a node
  isolated from the quorum campaigns alone and inflates its term; on heal,
  the stale-log node forces at most one disruptive re-election. With many
  nodes this churn is much more likely.
- openraft 0.9.26 also has no check-quorum auto-step-down
  ([`RAFT.md`](RAFT.md), line 354), so a partitioned leader stays `Leader`
  in its own view until proposals time out.

So it is the **number of voters**, not the election algorithm, that blocks
growth. A different election algorithm would not help while commits still
require a majority of 100 nodes.

## Proposal: fixed voter core, everyone else a learner

Keep ordinary Raft election and automatic failover, but restrict voting and
quorum to a small, fixed, odd-sized core (3 or 5). All additional nodes join
as **learners/non-voters**: they receive log replication and snapshots and
can serve as hot standbys, but they never campaign, never vote, and do not
count toward the commit majority.

This makes election traffic, term churn and commit latency constant as the
cluster grows from 3 to 100 nodes. It is the same arrangement used by etcd,
Consul, Kafka and TiKV for the same reason, and it is automatic — no operator
`promote` is involved, so it is not the manual mode.

### Configuration semantics (proposed)

- New repeatable CLI flag `--raft-voter <id>`; stored as an optional voter
  id set in `RaftConfig`.
- **Omitted (default):** all `--raft-peer` ids are voters, exactly as today.
  Existing deployments and docs/examples keep working byte-for-byte.
- **Present:** the listed ids are the voter core; every other `--raft-peer`
  id is registered as a learner. Constraints to validate at startup:
  - voter ids must be a subset of the declared peers;
  - at least one voter (operationally: odd, 3 or 5);
  - at least one peer remains a learner, otherwise use the default path.
- A learner can be promoted to voter deliberately later, via the existing
  `admin add-node`/`change_membership` flow, if the core needs to grow.
  Removing a voter continues to go through joint consensus.

## Change surface (implementation handoff)

All changes stay inside Raft mode, so the binary `is_raft_mode()` assumption
used in `src/repl/apply.rs`, `net.rs`, `ops.rs`, `src/sql/*` is unaffected —
no third `ReplMode` variant, no object store, no new transport.

1. `src/repl/raft.rs:529` — add the optional voter-id set to `RaftConfig`;
   thread it into the bootstrap path.
2. `src/bin/esuyo-server.rs` — parse/validate `--raft-voter` alongside
   `--raft-peer` (near lines 290, 579, 726, 1778-1813) and pass it through
   where `RaftConfig.peers` is built (~line 2094). Reject combination with
   non-Raft role flags, as `--raft-id` already does.
3. `src/repl/raft.rs:4992-4995` — seed bootstrap membership with
   `voters = configured voter set` and the remaining peers as learners.
4. Bootstrap rule in [`RAFT.md`](RAFT.md#membership) (line 571): only the
   smallest **voter** calls `initialize()` on a pristine cluster; learners
   join via AppendEntries as they already do transiently today.
5. `src/repl/raft.rs:4429-4473` — add a learner-only admin operation that
   performs `add_learner` without the following `AddVoters`; give
   `remove-node` a learner counterpart for symmetry. Keep `add-node`
   (learner + promote) behaviour unchanged.
6. Observability — expose the voter/learner split in `admin status` /
   `raft_state` (openraft already reports `learner`), so operators can
   confirm which nodes count toward quorum.
7. `docs/RAFT.md` — document the flag, the bootstrap rule, learner-only
   admin ops, and a "scaling beyond 5 nodes" section. Keep this proposal
   file as the record of the design decision.

## Verification plan

- Extend `tests/raft_membership.rs` with a case that boots 3 voters + N
  learners, checks that only voters hold votes, that a learner does not
  count toward commit, and that a learner can be promoted to voter.
- Probe at 3 / 10 / 50 / 100 nodes, locally first: measure election duration
  and commit latency, asserting they do not scale with node count. Reuse
  `tests/raft_cluster.rs` and `scripts/chaos_cluster.py` where possible.
- Fault cases: kill a voter (election still completes), kill many learners
  (writes keep committing), isolate a learner (no term inflation on heal),
  isolate a voter (existing no-pre-vote behaviour bounded to the core),
  snapshot install to a large learner set.

## Non-goals and known limits

- Reads from learners are **not** in scope. The gateway discovers the leader
  through the mirrored `role`/`raft_state` in admin status
  ([`GATEWAY.md`](GATEWAY.md)); serving reads from learners would be a
  separate change.
- The leader still has O(N) AppendEntries/snapshot fan-out. This is
  bandwidth and CPU, not quorum latency; the existing chunked snapshot
  stream and WAL throttles should be measured under a 100-learner load and
  tuned only if needed.
- Removing or replacing a voter still requires a joint-consensus membership
  change; that machinery already exists.
- With 4 voters the majority is 3, which buys nothing over 3 voters — use
  an odd core.

## Alternatives considered and rejected

- **Lease / ownership-token leader election with no quorum** (the QuestDB
  Enterprise-style shape). It scales trivially but requires a strongly
  consistent external lease authority and fencing tokens honoured by every
  node and client; automatic failover then rests on lease correctness
  rather than Raft safety. Much larger and riskier than bounding the voter
  set, and unnecessary for the stated goal.
- **Adding a third `ReplMode` with a different election algorithm.** This
  forces an audit of every `is_raft_mode()` branch and duplicates the WAL,
  apply, fencing and chaos-test machinery for no scaling benefit while
  commits still need a majority of all nodes.
- **Manual promotion.** Explicitly not wanted: failover must stay automatic.
