"""Phase 6a real-process Raft chaos harness.

Starts 3 real esuyo-server processes in Raft mode (ids 1..3) plus a
real esuyo-gateway, with an asyncio nemesis proxy (scripts/
raft_nemesis.py) on every directed node->node Raft edge. Ingest runs
through the gateway in deterministic 50-row batches (same row stream
as scripts/e2e_kill_test.py: rows cross day partitions constantly).

Seeded phases (NO operator promote anywhere; leader changes are
automatic):

  1. baseline ingest through the gateway, all nodes converge;
  2. hard-kill the leader mid-ingest -> automatic election -> settle
     on the linearizable count -> resume -> restart old leader;
  3. partition the leader away with the nemesis -> majority elects a
     new leader, partitioned writes never ack -> heal -> the
     uncommitted tail is truncated by Raft rules -> resume;
  4. hard-kill a follower mid-ingest (quorum keeps acking), restart;
  5. rolling kill+restart of two nodes;
  6. full-cluster kill + cold restart of all three nodes.

Invariants at every settle point: acknowledged rows present, count an
exact multiple of the batch size, rows are the exact deterministic
prefix (sum checks, no gaps/dupes), and at the end all three data
dirs are byte-identical. The leader-kill unavailability window
(kill -> first acked batch on the new leader) is reported.

Usage:  python scripts/raft_chaos.py [--seed N]
Run seeds 1..4 for the Phase 6a report.
"""
import argparse
import datetime
import hashlib
import os
import pathlib
import random
import shutil
import subprocess
import sys
import threading
import time

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import psycopg  # noqa: E402
from raft_nemesis import Nemesis  # noqa: E402
import chaos_util as cu  # noqa: E402

# Resolved in main() from ESUYO_BIN / ESUYO_TARGET, no hard-coded .exe name.
EXE = None
GW_EXE = None

NODE_IDS = [1, 2, 3]

SYMS = [f"SYM{i:02d}" for i in range(20)]
BASE = datetime.datetime(2026, 12, 11, 0, 0, 0)
BATCH = 50


def row(i):
    ts = BASE + datetime.timedelta(seconds=i * 20000)
    return (
        ts.strftime("%Y-%m-%d %H:%M:%S.") + f"{(i * 13) % 1000:03d}",
        SYMS[i % 20],
        (i * 7919 % 100000) / 100.0,
        i % 997 + 1,
    )


def batch_sql(lo, hi):
    vals = ",".join(
        f"('{t}','{s}',{p},{q})" for t, s, p, q in (row(i) for i in range(lo, hi))
    )
    return "INSERT INTO trades VALUES " + vals


def files_digest(base):
    out = {}
    for p in sorted(pathlib.Path(base).rglob("*")):
        if not p.is_file():
            continue
        rel = p.relative_to(base).as_posix()
        top = rel.split("/")[0]
        if (
            top == "wal"
            or rel.startswith(".")
            or rel == "snapshot.manifest"
            or rel.endswith((".attrs", ".gidx", ".closed"))
            or "/." in rel
        ):
            continue
        out[rel] = hashlib.sha256(p.read_bytes()).hexdigest()
    return out


def _error_text(e):
    """Full client-visible error incl. SQLSTATE when psycopg exposes it
    (the pre-#28 harness discarded the exception entirely, so a resume
    failure could not be classified from the log)."""
    code = getattr(e, "sqlstate", None)
    if not code:
        code = getattr(getattr(e, "diag", None), "sqlstate", None)
    return f"sqlstate={code} {e!r}" if code else repr(e)


class Ingest(threading.Thread):
    """Inserts batches [next, ...) through the gateway until stop_at
    or the first error (outcome of that batch is then unknown).

    With retry_transient (the resume ingests after a leader kill /
    partition heal / cold restart), a failed batch is NOT retried
    blindly and does NOT halt the run: its outcome is unknown (the
    batch may have landed on the new leader despite a client-visible
    40001/08006/57P03-class error), so the leader row count is
    reconciled first via leader_count() (cu.reconcile_retry, the same
    discipline chaos_cluster.Ingest got in #156): count == next ->
    batch never landed, safe to retry; count == hi -> batch landed,
    advance without re-executing; anything else -> explicit failure.
    Every error is recorded in last_error with its SQLSTATE.
    """

    def __init__(self, start_row, stop_at, gw_port, retry_transient=False,
                 leader_count=None, conn_factory=None):
        super().__init__(daemon=True)
        self.gw_port = gw_port
        self.next = start_row
        self.acked = start_row
        self.stop_at = stop_at
        self.errors = 0
        self.retries = 0
        self.reconciled = 0
        self.last_error = None
        self.retry_transient = retry_transient
        self.leader_count = leader_count
        self.conn_factory = conn_factory
        self.halt = False
        self.first_ack_after = None  # set by watcher loop in main

    def _connect(self):
        if self.conn_factory is not None:
            return self.conn_factory()
        return psycopg.connect(
            f"host=127.0.0.1 port={self.gw_port} user=esuyo "
            f"dbname=esuyo connect_timeout=5",
            autocommit=True,
        )

    def _reconcile_count(self):
        if self.leader_count is None:
            return None
        try:
            return self.leader_count()
        except Exception:
            return None

    def run(self):
        c = None
        while self.next < self.stop_at and not self.halt:
            hi = min(self.next + BATCH, self.stop_at)
            try:
                if c is None or c.closed:
                    c = self._connect()
                c.execute(batch_sql(self.next, hi))
                self.next = hi
                self.acked = hi
                if self.first_ack_after is None:
                    self.first_ack_after = time.time()
            except Exception as e:
                self.last_error = _error_text(e)
                print(f"  ingest error at {self.next} "
                      f"[{time.strftime('%H:%M:%S', time.gmtime())}]: {self.last_error}")
                if self.retry_transient and self.leader_count is not None \
                        and self.retries < 30:
                    try:
                        if c is not None:
                            c.close()
                    except Exception:
                        pass
                    c = None
                    count = self._reconcile_count()
                    action = None if count is None else cu.reconcile_retry(count, self.next, hi)
                    if action == "advance":
                        self.reconciled += 1
                        print(f"  ingest reconciled at {self.next}: leader count={count} "
                              f"already includes batch to {hi}; advancing without retry")
                        self.next = hi
                        self.acked = hi
                        if self.first_ack_after is None:
                            self.first_ack_after = time.time()
                        time.sleep(0.5)
                        continue
                    if action == "retry":
                        self.retries += 1
                        print(f"  ingest retry at {self.next}: leader count={count} "
                              f"shows batch did not land")
                        time.sleep(0.5)
                        continue
                    self.errors += 1
                    self.last_error = (
                        f"ingest reconcile failed at {self.next}: "
                        f"leader count={count} for batch [{self.next},{hi}) "
                        f"after error {self.last_error}")
                    print(f"  {self.last_error}")
                    self.halt = True
                    continue
                self.errors += 1
                c = None
                self.halt = True  # unknown outcome: caller settles
        try:
            if c is not None and not c.closed:
                c.close()
        except Exception:
            pass


class Chaos:
    def __init__(self, seed):
        self.seed = seed
        self.rng = random.Random(seed)
        self.root = pathlib.Path(__file__).parent / f"work_raft_seed{seed}"
        self.sec = self.root / "secret.txt"
        self.dirs = {i: self.root / f"node{i}" for i in NODE_IDS}
        self.procs = {}  # node id -> Popen, plus "gateway"
        self._in_startup = False
        self._alloc_ports()
        self.unavailability = []

    def _alloc_ports(self):
        # Free ports per run: several harnesses share this node.  The
        # batch can still be stolen in the gap before a child binds it;
        # startup respawns with a fresh batch (see _reset_startup), which
        # must also rebuild the nemesis edges onto the new raft ports.
        p = cu.free_ports(7)
        self.pg = {nid: p[i] for i, nid in enumerate(NODE_IDS)}
        self.raft = {nid: p[3 + i] for i, nid in enumerate(NODE_IDS)}
        self.gw_port = p[6]
        self.nem = Nemesis()
        for src in NODE_IDS:
            for dst in NODE_IDS:
                if src != dst:
                    self.nem.add_edge(
                        f"{src}->{dst}", "127.0.0.1", 0, "127.0.0.1", self.raft[dst]
                    )

    def _proc_logs(self):
        pairs = [(self.procs.get(nid), self.root / f"node{nid}.log")
                 for nid in NODE_IDS]
        pairs.append((self.procs.get("gateway"), self.root / "gateway.log"))
        return pairs

    def _reset_startup(self):
        """Between startup respawn attempts: kill only our own procs,
        stop the nemesis, wipe the startup node dirs and node logs
        (logs are append-mode, so the absorbed EADDRINUSE must not
        survive to be counted) and the root-level raft meta files
        (persisted next to the data dirs; left behind, a restored vote
        keeps the respawned cluster a passive learner forever), then
        allocate a fresh port batch."""
        self.kill_all()
        self.procs.clear()
        self.nem.stop()
        for d in self.dirs.values():
            if d.exists():
                shutil.rmtree(d)
        cu.wipe_raft_meta_files(self.root)
        for _proc, logpath in self._proc_logs():
            try:
                logpath.unlink()
            except OSError:
                pass
        self._alloc_ports()

    def _start_all(self):
        """Initial startup only (nemesis + nodes + gateway).  Later
        mid-chaos ``start_node`` calls do not go through here and stay
        fail-fast: every node is spawned with all peers' ports, so one
        node's ports cannot change mid-startup."""
        self._in_startup = True
        try:
            self.nem.start()
            for nid in NODE_IDS:
                self.start_node(nid)
            self.start_gateway()
        finally:
            self._in_startup = False

    # -- process management -------------------------------------------

    def start_node(self, nid):
        args = [
            EXE,
            "--data-dir", str(self.dirs[nid]),
            "--listen", f"127.0.0.1:{self.pg[nid]}",
            "--auth", "trust",
            "--raft-id", str(nid),
            "--raft-listen", f"127.0.0.1:{self.raft[nid]}",
            "--raft-election-timeout-ms", "1000-2000",
            "--raft-heartbeat-ms", "150",
            "--raft-read-mode", "readindex",
            "--cluster-secret-file", str(self.sec),
        ]
        for pid in NODE_IDS:
            args += ["--raft-peer", f"{pid}=127.0.0.1:{self.pg[pid]}@127.0.0.1:{self.raft[pid]}"]
        for pid in NODE_IDS:
            if pid != nid:
                args += [
                    "--raft-proxy-peer",
                    f"{pid}={self.nem.listen_addr(f'{nid}->{pid}')}",
                ]
        p = cu.spawn(args, self.root / f"node{nid}.log")
        self.procs[nid] = p
        self.wait_pg(self.pg[nid], f"node{nid}", proc=p)
        print(f"  started node {nid} pid={p.pid}")

    def start_gateway(self):
        args = [
            GW_EXE,
            "--listen", f"127.0.0.1:{self.gw_port}",
            "--auth", "trust",
            "--backend-auth", "trust",
            "--backend-user", "esuyo",
            "--cluster-secret-file", str(self.sec),
            "--poll-interval-ms", "200",
            "--max-lag-records", "1000000",
            "--wait-for-seq-timeout-ms", "5000",
        ]
        for nid in NODE_IDS:
            args += ["--node", f"127.0.0.1:{self.pg[nid]}@127.0.0.1:{self.raft[nid]}"]
        p = cu.spawn(args, self.root / "gateway.log")
        self.procs["gateway"] = p
        self.wait_pg(self.gw_port, "gateway", proc=p)
        print(f"  started gateway pid={p.pid}")

    def log_paths(self):
        return [self.root / f"{n}.log"
                for n in ("node1", "node2", "node3", "gateway")]

    def wait_pg(self, port, name, proc=None):
        # Readiness is a real trivial query, not a bare connect: under
        # load a node can be listening while its startup heal is still
        # running, and the previous short poll then reported a spurious
        # "did not come up".  cu.wait_ready fails fast (with log tails)
        # if the process died, and otherwise waits a load-scaled
        # bounded timeout (120s idle, up to 180s at high load).
        def probe():
            with psycopg.connect(
                f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo "
                f"connect_timeout=5",
                autocommit=True,
            ) as c:
                c.execute("SELECT 1").fetchone()

        cu.wait_ready(name, port, proc, probe, workdir=self.root,
                      log_paths=self.log_paths(),
                      print_context=not self._in_startup)

    def hard_kill(self, nid):
        p = self.procs[nid]
        # Only the Popen we started (and its own process group on POSIX).
        cu.terminate(p)
        print(f"  killed node {nid} (pid {p.pid}) "
              f"at {time.strftime('%H:%M:%S', time.gmtime())} UTC")

    def kill_all(self):
        for name, p in list(self.procs.items()):
            cu.terminate(p)
            print(f"  cleaned up {name} (pid {p.pid})")

    def alive(self, nid):
        p = self.procs.get(nid)
        return p is not None and p.poll() is None

    # -- discovery / queries -------------------------------------------

    def admin_status(self, nid):
        cmd = [
            EXE, "admin",
            "--addr", f"127.0.0.1:{self.raft[nid]}",
            "status",
            "--cluster-secret-file", str(self.sec),
        ]
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        rows = {}
        for line in out.stdout.splitlines():
            if "=" in line:
                k, _, v = line.partition("=")
                rows[k.strip()] = v.strip()
        return rows

    def leader_of(self, exclude=()):
        """Node id whose admin status reports raft_state=leader."""
        for nid in NODE_IDS:
            if nid in exclude or not self.alive(nid):
                continue
            try:
                rows = self.admin_status(nid)
            except Exception:
                continue
            if rows.get("raft_state") == "leader":
                return nid
        return None

    def wait_leader(self, timeout=30, exclude=()):
        deadline = time.time() + timeout
        while time.time() < deadline:
            lid = self.leader_of(exclude=exclude)
            if lid is not None:
                return lid
            time.sleep(0.25)
        raise SystemExit(f"no leader elected within {timeout}s (exclude={exclude})")

    def pg_query(self, port, sql):
        with psycopg.connect(
            f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=5",
            autocommit=True,
        ) as c:
            cur = c.execute(sql)
            return cur.fetchall() if cur.description else []

    def pg_count(self, nid):
        return self.pg_query(self.pg[nid], "SELECT count(*) FROM trades")[0][0]

    def gw_count(self):
        return self.pg_query(self.gw_port, "SELECT count(*) FROM trades")[0][0]

    def wait_counts(self, want, timeout=60):
        deadline = time.time() + timeout
        last = {}
        while time.time() < deadline:
            ok = True
            for nid in NODE_IDS:
                if not self.alive(nid):
                    continue
                try:
                    last[nid] = self.pg_count(nid)
                except Exception:
                    ok = False
                    continue
                if last[nid] != want:
                    ok = False
            if ok and all(last[n] == want for n in NODE_IDS if self.alive(n)):
                return
            time.sleep(0.5)
        raise SystemExit(f"nodes never converged to {want}: last={last}")

    def settle_count(self, leader_id, min_wait=5.0):
        """Wait out ambiguous in-flight batches, then read the count
        on the (linearizable) leader. Two equal reads at least
        min_wait after the disturbance; margin covers >=2 election
        timeouts so a late commit by a deposed leader is observed
        (a lone partitioned leader cannot commit at all)."""
        t0 = time.time()
        best = -1
        stable_since = None
        while True:
            try:
                n = self.pg_count(leader_id)
            except Exception:
                n = -1
            if n > best:
                best = n
                stable_since = time.time()
            elapsed = time.time() - t0
            if (
                stable_since is not None
                and time.time() - stable_since >= 1.0
                and elapsed >= min_wait
                and best >= 0
            ):
                break
            if elapsed > 60:
                raise SystemExit("settle_count timed out")
            time.sleep(0.5)
        assert best % BATCH == 0, f"PARTIAL BATCH: settled count {best}"
        return best

    def assert_prefix(self, nid_or_port_count):
        n = nid_or_port_count
        exp_px = round(sum(row(i)[2] for i in range(n)), 4)
        exp_qty = sum(row(i)[3] for i in range(n))
        got = self.pg_query(self.pg[self.leader_of() or 1], "SELECT sum(px), sum(qty) FROM trades")[0]
        assert abs(got[0] - exp_px) < 1e-6 * max(1, exp_px) and got[1] == exp_qty, (
            got, exp_px, exp_qty,
        )

    def gw_create(self):
        # The first statement through the gateway cannot succeed until
        # the cluster has a leader; retry with backoff for a bounded,
        # load-scaled budget (120s, up to 180s at high load), printing
        # why each attempt is being retried.  A lost client-side race
        # that was actually applied shows as "already exists": success.
        def create_once():
            try:
                with psycopg.connect(
                    f"host=127.0.0.1 port={self.gw_port} user=esuyo dbname=esuyo "
                    f"connect_timeout=5",
                    autocommit=True,
                ) as c:
                    c.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            except Exception as e:
                if "already exists" in str(e):
                    return
                raise

        cu.retry_until("CREATE TABLE via gateway", create_once,
                       workdir=self.root, log_paths=self.log_paths(),
                       procs=[self.procs.get("gateway")])

    def leader_count_reconcile(self, tries=15):
        """Exact row count on the current Raft leader (direct node
        read, never via the gateway), or None after `tries` attempts.
        Used to reconcile a resume-ingest batch whose client-visible
        outcome is unknown."""
        for _ in range(tries):
            lid = self.leader_of()
            if lid is not None:
                try:
                    return self.pg_count(lid)
                except Exception:
                    pass
            time.sleep(0.4)
        return None

    def run_ingest(self, start, stop, retry_transient=False):
        ing = Ingest(start, stop, self.gw_port,
                     retry_transient=retry_transient,
                     leader_count=self.leader_count_reconcile
                     if retry_transient else None)
        ing.start()
        ing.join(timeout=180)
        assert not ing.is_alive(), "ingest thread stuck"
        return ing

    # -- phases ---------------------------------------------------------

    def phase_baseline(self):
        print("[1] baseline ingest 500 through gateway")
        self.gw_create()
        ing = self.run_ingest(0, 500)
        assert ing.errors == 0 and ing.acked == 500, (ing.errors, ing.acked)
        self.wait_counts(500)
        leader = self.wait_leader()
        self.assert_prefix(500)
        print(f"    converged at 500, leader=node{leader}")
        return 500

    def phase_leader_kill(self, acked):
        leader = self.wait_leader()
        print(f"[2] kill leader node{leader} mid-ingest (acked={acked})")
        ing = Ingest(acked, acked + 2000, self.gw_port)
        ing.start()
        time.sleep(self.rng.uniform(0.3, 1.2))
        t_kill = time.time()
        self.hard_kill(leader)
        ing.join(timeout=60)
        new_leader = self.wait_leader(exclude={leader})
        settled = self.settle_count(new_leader, min_wait=5.0)
        assert settled >= ing.acked, (
            f"ACKED WRITE LOST: settled {settled} < acked {ing.acked}"
        )
        print(f"    new leader=node{new_leader}, settled count={settled} "
              f"(client acked {ing.acked})")
        # Resume; measure kill -> first acked batch on the new leader.
        target = settled + 1000
        ing2 = Ingest(settled, target, self.gw_port, retry_transient=True,
                      leader_count=self.leader_count_reconcile)
        t_resume = time.time()
        ing2.start()
        while ing2.is_alive():
            if ing2.first_ack_after is not None:
                break
            time.sleep(0.05)
        if ing2.first_ack_after is not None:
            window = ing2.first_ack_after - t_kill
        else:
            window = time.time() - t_kill
        self.unavailability.append(window)
        ing2.join(timeout=180)
        assert ing2.acked == target and ing2.errors == 0, (
            ing2.errors, ing2.acked, ing2.last_error,
            f"retries={ing2.retries} reconciled={ing2.reconciled}")
        print(f"    resumed to {target}; unavailability window {window:.2f}s "
              f"(kill->first ack; settle itself took {t_resume - t_kill:.2f}s incl. "
              f"guards)")
        print(f"    restart old leader node{leader}")
        self.start_node(leader)
        self.wait_counts(target)
        self.assert_prefix(target)
        return target

    def phase_partition(self, acked):
        leader = self.wait_leader()
        print(f"[3] partition leader node{leader} away (acked={acked})")
        self.nem.partition(leader, NODE_IDS)
        ing = Ingest(acked, acked + 500, self.gw_port)
        ing.start()
        new_leader = self.wait_leader(timeout=30, exclude={leader})
        print(f"    majority elected node{new_leader}")
        self.nem.heal_all()
        ing.join(timeout=60)
        settled = self.settle_count(new_leader, min_wait=5.0)
        assert settled >= acked, f"settled {settled} < baseline acked {acked}"
        print(f"    healed; settled={settled} (partitioned ingest acked={ing.acked} "
              f"errors={ing.errors})")
        target = settled + 500
        ing2 = self.run_ingest(settled, target, retry_transient=True)
        assert ing2.errors == 0 and ing2.acked == target, (
            ing2.errors, ing2.acked, ing2.last_error,
            f"retries={ing2.retries} reconciled={ing2.reconciled}")
        self.wait_counts(target)
        self.assert_prefix(target)
        return target

    def phase_follower_kill(self, acked):
        leader = self.wait_leader()
        followers = [n for n in NODE_IDS if n != leader]
        victim = self.rng.choice(followers)
        print(f"[4] kill follower node{victim} mid-ingest (acked={acked})")
        ing = Ingest(acked, acked + 1000, self.gw_port)
        ing.start()
        time.sleep(self.rng.uniform(0.3, 1.0))
        self.hard_kill(victim)
        ing.join(timeout=120)
        assert ing.errors == 0 and ing.acked == acked + 1000, (
            f"quorum ingest broke: errors={ing.errors} acked={ing.acked}"
        )
        print("    quorum kept acking; restart follower")
        self.start_node(victim)
        self.wait_counts(acked + 1000)
        self.assert_prefix(acked + 1000)
        return acked + 1000

    def phase_rolling(self, acked):
        victims = self.rng.sample(NODE_IDS, 2)
        print(f"[5] rolling kill+restart {victims} (acked={acked})")
        for victim in victims:
            self.hard_kill(victim)
            time.sleep(1.0)
            self.start_node(victim)
            self.wait_counts(acked)
            self.wait_leader()
        return acked

    def phase_full_kill(self, acked):
        print(f"[6] full-cluster kill + cold restart (acked={acked})")
        for nid in NODE_IDS:
            self.hard_kill(nid)
        time.sleep(1.0)
        for nid in NODE_IDS:
            self.start_node(nid)
        leader = self.wait_leader()
        settled = self.settle_count(leader, min_wait=3.0)
        assert settled == acked, f"cold restart count {settled} != acked {acked}"
        target = settled + 500
        ing = self.run_ingest(settled, target, retry_transient=True)
        assert ing.errors == 0 and ing.acked == target, (
            ing.errors, ing.acked, ing.last_error,
            f"retries={ing.retries} reconciled={ing.reconciled}")
        self.wait_counts(target)
        print(f"    cold restart intact at {acked}, resumed to {target}")
        return target

    def final_check(self, final):
        print("[final] prefix + byte-identical + gateway count checks")
        self.assert_prefix(final)
        for nid in NODE_IDS:
            n = self.pg_count(nid)
            assert n == final, f"node{nid} count {n} != {final}"
        gw = self.gw_count()
        assert gw == final, f"gateway count {gw} != {final}"
        time.sleep(1.0)
        digs = {nid: files_digest(self.dirs[nid]) for nid in NODE_IDS}
        ref = digs[NODE_IDS[0]]
        for nid in NODE_IDS[1:]:
            only_ref = sorted(set(ref) - set(digs[nid]))
            only_cur = sorted(set(digs[nid]) - set(ref))
            diff = sorted(k for k in ref if k in digs[nid] and ref[k] != digs[nid][k])
            print(f"    node1 vs node{nid}: files={len(ref)}/{len(digs[nid])} "
                  f"only1={only_ref[:3]} onlyN={only_cur[:3]} diff={diff[:3]}")
            assert not only_ref and not only_cur and not diff, "DATA DIRS DIFFER"
        print(f"    all nodes byte-identical at count={final}")

    def run(self):
        if self.root.exists():
            shutil.rmtree(self.root)
        self.root.mkdir(parents=True)
        self.sec.write_text("raft-chaos-secret")
        try:
            # Startup-only respawn on a bind conflict (#155): a fresh
            # port batch + wiped startup state (nemesis rebuilt onto the
            # new raft ports), before any ingest.  Any other startup
            # failure stays fail-fast with log tails (handler below).
            cu.start_cluster_with_respawn(
                self._start_all, self._proc_logs, self._reset_startup)
            acked = self.phase_baseline()
            acked = self.phase_leader_kill(acked)
            acked = self.phase_partition(acked)
            acked = self.phase_follower_kill(acked)
            acked = self.phase_rolling(acked)
            acked = self.phase_full_kill(acked)
            self.final_check(acked)
            wins = ", ".join(f"{w:.2f}s" for w in self.unavailability)
            print(f"RAFT CHAOS SEED {self.seed} PASSED "
                  f"(final={acked}, unavailability=[{wins}])")
        except BaseException as e:
            # Any failure must be diagnosable from the log alone: work
            # dir plus the tail of every node/gateway log.
            if not getattr(e, "_chaos_context_printed", False):
                print(cu.failure_context(self.root, self.log_paths()),
                      flush=True)
            raise
        finally:
            self.kill_all()
            self.nem.stop()
            print(f"  work dir kept at {self.root}")


def main():
    global EXE, GW_EXE
    ap = argparse.ArgumentParser(description="Phase 6a Raft chaos harness")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--self-test", action="store_true",
                    help="inject the guarded faults and verify every detector fires; "
                         "exits non-zero if any invariant can pass vacuously")
    args = ap.parse_args()
    if args.self_test:
        return cu.self_test()
    EXE = cu.find_binary("server")
    GW_EXE = cu.find_binary("gateway")
    Chaos(args.seed).run()
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main() or 0)
    except Exception as e:
        print(f"RAFT CHAOS VIOLATION: {e!r}", file=sys.stderr)
        sys.exit(1)
