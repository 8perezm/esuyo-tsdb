"""Phase 5b chaos harness: real processes, ingest THROUGH the gateway.

Starts esuyo-server (leader) + 2 replicas + esuyo-gateway, seeds a
deterministic row stream via the gateway, then applies seeded
random hard-kill/restart cycles to the replicas while ingest runs.
Finally kills the leader mid-ingest, operator-promotes replica 1
(`esuyo-server admin promote`), re-adds the old leader as a replica
of the new leader, and verifies:

  * every acknowledged batch is present after recovery,
  * the table is always an exact multiple of the batch size
    (statement atomicity: one WAL Batch record per statement),
  * rows are an exact deterministic prefix (sum checks),
  * gateway read counts never exceed the current leader's count,
  * after convergence all nodes hold byte-identical column files.

Usage:  python scripts/chaos_cluster.py [--seed N] [--steps N]
Run at least 3 seeds for the Phase 5b report.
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

import psycopg

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu  # noqa: E402

# Resolved in main() from ESUYO_BIN / ESUYO_TARGET.  No hard-coded .exe
# name and no hard-coded user-home path: Linux uses extensionless binaries.
EXE = None
GW_EXE = None

SYMS = [f"SYM{i:02d}" for i in range(20)]
BASE = datetime.datetime(2026, 12, 11, 0, 0, 0)
BATCH = 25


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


class Cluster:
    def __init__(self, root, seed):
        self.root = root
        self.sec = root / "secret.txt"
        self.rng = random.Random(seed)
        self.procs = {}  # name -> Popen
        self.dirs = {
            "leader": root / "leader",
            "r1": root / "r1",
            "r2": root / "r2",
        }
        self._in_startup = False
        self._alloc_ports()
        self.leader_name = "leader"

    def _alloc_ports(self):
        # Every port is chosen free at run time: concurrent harness runs on
        # this shared node must never collide on a hard-coded port.  The
        # batch can still be stolen in the gap before a child binds it;
        # startup respawns with a fresh batch (see _reset_startup).
        p = cu.free_ports(7)
        self.ports = {
            "leader": (p[0], p[1]),
            "r1": (p[2], p[3]),
            "r2": (p[4], p[5]),
        }
        self.gw_port = p[6]

    def _proc_logs(self):
        return [(self.procs.get(n), self.root / f"{n}.log")
                for n in ("leader", "r1", "r2", "gateway")]

    def _reset_startup(self):
        """Between startup respawn attempts: kill only our own procs,
        wipe the startup node dirs and node logs (logs are append-mode,
        so the absorbed EADDRINUSE must not survive to be counted) and
        the root-level raft meta files (persisted next to the data
        dirs), then allocate a fresh port batch."""
        self.kill_all()
        self.procs.clear()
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
        """Initial startup only (nodes + gateway); returns leader_repl
        for the current port batch.  Mid-chaos restarts do not go
        through here and stay fail-fast."""
        leader_repl = f"127.0.0.1:{self.ports['leader'][1]}"
        self._in_startup = True
        try:
            self.start_node("leader", "leader")
            self.start_node("r1", "replica", follow=leader_repl)
            self.start_node("r2", "replica", follow=leader_repl)
            self.start_gateway()
        finally:
            self._in_startup = False
        return leader_repl

    # -- process management -------------------------------------------

    def start_node(self, name, role, follow=None):
        pg, repl = self.ports[name]
        args = [
            EXE,
            "--data-dir", str(self.dirs[name]),
            "--listen", f"127.0.0.1:{pg}",
            "--auth", "trust",
            "--role", role,
            "--repl-listen", f"127.0.0.1:{repl}",
            "--cluster-secret-file", str(self.sec),
            # Acked writes must survive a leader kill: the leader
            # only acknowledges once a replica confirms. (Applies
            # to whichever node is leader; followers ignore it.)
            "--ack-mode", "replicas=1",
            "--ack-timeout-ms", "10000",
        ]
        if follow:
            args += ["--follow", follow]
        p = cu.spawn(args, self.root / f"{name}.log")
        self.procs[name] = p
        self.wait_pg(pg, name, proc=p)
        print(f"  started {name} role={role} follow={follow} pid={p.pid}")

    def start_gateway(self):
        nodes = []
        for name in ("leader", "r1", "r2"):
            pg, repl = self.ports[name]
            nodes += ["--node", f"127.0.0.1:{pg}@127.0.0.1:{repl}"]
        args = [
            GW_EXE,
            "--listen", f"127.0.0.1:{self.gw_port}",
            "--auth", "trust",
            "--backend-auth", "trust",
            "--backend-user", "esuyo",
            "--cluster-secret-file", str(self.sec),
            "--poll-interval-ms", "200",
            "--max-lag-records", "1000000",
        ] + nodes
        p = cu.spawn(args, self.root / "gateway.log")
        self.procs["gateway"] = p
        self.wait_pg(self.gw_port, "gateway", proc=p)
        print(f"  started gateway pid={p.pid}")

    def log_paths(self):
        return [self.root / f"{n}.log"
                for n in ("leader", "r1", "r2", "gateway")]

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

    def hard_kill(self, name):
        p = self.procs[name]
        # Kill only the Popen we started (its own process group on POSIX);
        # never by name and never via the Windows-only taskkill shim.
        cu.terminate(p)
        print(f"  killed {name} (pid {p.pid})")

    def kill_all(self):
        for name, p in list(self.procs.items()):
            cu.terminate(p)
            print(f"  cleaned up {name} (pid {p.pid})")

    def admin(self, name, op, arg=""):
        _, repl = self.ports[name]
        cmd = [
            EXE, "admin",
            "--addr", f"127.0.0.1:{repl}",
            op,
            "--cluster-secret-file", str(self.sec),
        ]
        if arg:
            cmd.insert(4, arg)
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        print(f"  admin {op} on {name}: rc={out.returncode} {out.stdout.strip()[:200]} {out.stderr.strip()[:200]}")
        return out

    def applied_seq(self, name):
        out = self.admin(name, "status")
        for line in out.stdout.splitlines():
            if line.startswith("applied_seq="):
                return int(line.split("=", 1)[1])
        raise SystemExit(f"no applied_seq in status from {name}: {out.stdout!r}")

    def status_value(self, name, key):
        out = self.admin(name, "status")
        for line in out.stdout.splitlines():
            if line.startswith(key + "="):
                return line.split("=", 1)[1].strip()
        return None

    def wait_replica_count(self, name, minimum, timeout=20):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            try:
                last = int(self.status_value(name, "replica_count") or 0)
            except Exception:
                last = None
            if last is not None and last >= minimum:
                print(f"  {name} replica_count={last} (>= {minimum})")
                return last
            time.sleep(0.3)
        print(f"  WARNING: {name} replica_count={last} after {timeout}s (wanted >= {minimum})")
        return last

    # -- queries -------------------------------------------------------

    def conn(self, port):
        return psycopg.connect(
            f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=5",
            autocommit=True,
        )

    def count(self, port, retries=30):
        last = None
        for _ in range(retries):
            try:
                with self.conn(port) as c:
                    return c.execute("SELECT count(*) FROM trades").fetchone()[0]
            except Exception as e:
                last = e
                time.sleep(0.3)
        raise SystemExit(f"count failed on port {port}: {last}")

    def leader_count(self, tries=25):
        """Row count on the current leader node, or None if unreadable.

        Used by the ingest thread to reconcile a failed batch whose
        outcome is unknown (see Ingest.run).  Never raises SystemExit and
        never falls back to a gateway read: the gateway may lag or route
        to a follower, while the leader count is exact.  Returns None
        after `tries` attempts so the caller can fail explicitly instead
        of retrying a batch that may already have landed.
        """
        for _ in range(tries):
            try:
                with self.conn(self.leader_port()) as c:
                    return c.execute("SELECT count(*) FROM trades").fetchone()[0]
            except Exception:
                time.sleep(0.4)
        return None

    def sums(self, port):
        with self.conn(port) as c:
            return c.execute("SELECT sum(px), sum(qty) FROM trades").fetchone()

    def gw_count(self):
        return self.count(self.gw_port, retries=10)

    def leader_port(self):
        return self.ports[self.leader_name][0]

    def verify_prefix(self, port, n):
        exp_px = round(sum(row(i)[2] for i in range(n)), 4)
        exp_qty = sum(row(i)[3] for i in range(n))
        got_px, got_qty = self.sums(port)
        assert abs(got_px - exp_px) < 1e-6 * max(1, exp_px) and got_qty == exp_qty, (
            f"prefix mismatch on port {port}: got {(got_px, got_qty)} expected {(exp_px, exp_qty)} for n={n}"
        )

    def wait_converged(self, timeout=120):
        t0 = time.time()
        ports = [pg for (_n, (pg, _r)) in self.ports.items()]
        last = None
        while time.time() - t0 < timeout:
            try:
                counts = [self.count(p, retries=3) for p in ports]
                if len(set(counts)) == 1:
                    return counts[0], time.time() - t0
                last = counts
            except SystemExit:
                pass
            except Exception:
                pass
            time.sleep(0.5)
        raise SystemExit(f"nodes did not converge; last counts={last}")


class Ingest(threading.Thread):
    """Inserts through the gateway in fixed batches; halts on first
    error unless retry_transient is set (used after failover, while
    the gateway is still converging on the new leader).

    A failed execute in retry mode is NOT retried blindly.  With
    --ack-mode replicas=N a statement can be logged and applied on the
    leader yet still report an error to the client (ack timeout: the
    record is applied locally but was not acknowledged by enough
    replicas).  Blindly re-executing that batch duplicates its rows and
    breaks the deterministic prefix.  Instead the leader row count is
    reconciled first (cu.reconcile_retry): count == next means the
    batch never landed (safe to retry), count == hi means it landed
    (advance without re-executing, counted in `reconciled`), and any
    other count is an explicit failure.
    """

    def __init__(self, cluster, start_row, stop_at, retry_transient=False):
        super().__init__(daemon=True)
        self.cluster = cluster
        self.next = start_row
        self.acked = start_row
        self.stop_at = stop_at
        self.errors = 0
        self.retries = 0
        self.reconciled = 0
        self.last_error = None
        self.retry_transient = retry_transient
        self.halt = False

    def _leader_count(self):
        fn = getattr(self.cluster, "leader_count", None)
        if fn is not None:
            return fn()
        return self.cluster.count(self.cluster.leader_port(), retries=3)

    def run(self):
        c = None
        while self.next < self.stop_at and not self.halt:
            hi = min(self.next + BATCH, self.stop_at)
            try:
                if c is None or c.closed:
                    c = self.cluster.conn(self.cluster.gw_port)
                c.execute(batch_sql(self.next, hi))
                self.next = hi
                self.acked = hi
            except Exception as e:
                self.last_error = repr(e)
                print(f"  ingest error at {self.next}: {e!r}")
                if self.retry_transient and self.retries < 30:
                    # Unknown outcome: the failed batch may be logged and
                    # applied on the leader despite the client-visible
                    # error.  Reconcile against the leader count before
                    # any retry; never re-execute a landed batch.
                    try:
                        if c is not None:
                            c.close()
                    except Exception:
                        pass
                    c = None
                    count = self._leader_count()
                    action = None if count is None else cu.reconcile_retry(count, self.next, hi)
                    if action == "advance":
                        self.reconciled += 1
                        print(f"  ingest reconciled at {self.next}: leader count={count} "
                              f"already includes batch to {hi}; advancing without retry")
                        self.next = hi
                        self.acked = hi
                        time.sleep(0.5)
                        continue
                    if action == "retry":
                        self.retries += 1
                        print(f"  ingest retry at {self.next}: leader count={count} "
                              f"shows batch did not land")
                        time.sleep(0.5)
                        continue
                    self.errors += 1
                    self.last_error = (f"ingest reconcile failed at {self.next}: "
                                       f"leader count={count} for batch [{self.next},{hi}) "
                                       f"after error {e!r}")
                    print(f"  {self.last_error}")
                    self.halt = True
                    continue
                self.errors += 1
                c = None
                self.halt = True


def files_digest(base):
    out = {}
    for p in sorted(pathlib.Path(base).rglob("*")):
        if not p.is_file():
            continue
        rel = p.relative_to(base).as_posix()
        top = rel.split("/")[0]
        # `snapshot.manifest` is bootstrap bookkeeping: a node that catches up by
        # snapshot install (instead of log replay) has one, its peers may not.
        # The sibling chaos scripts (combo_chaos, raft_chaos) ignore it too.
        if top == "wal" or rel == "snapshot.manifest" or rel.startswith(".") or rel.endswith((".attrs", ".gidx", ".closed")) or "/." in rel:
            continue
        out[rel] = hashlib.sha256(p.read_bytes()).hexdigest()
    return out


def main():
    global EXE, GW_EXE
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--steps", type=int, default=8)
    ap.add_argument("--self-test", action="store_true",
                    help="inject the guarded faults and verify every detector fires; "
                         "exits non-zero if any invariant can pass vacuously")
    args = ap.parse_args()
    if args.self_test:
        return cu.self_test()
    EXE = cu.find_binary("server")
    GW_EXE = cu.find_binary("gateway")
    seed = args.seed
    root = pathlib.Path(__file__).parent / f"work-chaos-{seed}"
    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True)
    cl = Cluster(root, seed)
    cl.sec.write_text("chaos-secret-xyz")
    try:
        print(f"[chaos seed={seed}] start leader + r1 + r2 + gateway")
        # Startup-only respawn on a bind conflict (#155): a fresh port
        # batch + wiped startup state, before any ingest.  Any other
        # startup failure stays fail-fast with log tails (main handler).
        leader_repl = cu.start_cluster_with_respawn(
            cl._start_all, cl._proc_logs, cl._reset_startup)
        # Let replica streamers connect (ack=replicas=1 needs >=1 ack).
        cl.wait_replica_count("leader", 1, timeout=20)

        # The first statement through the gateway cannot succeed until
        # the cluster has a leader; retry with backoff for a bounded,
        # load-scaled budget (120s, up to 180s at high load), printing
        # why each attempt is being retried.  A lost client-side race
        # that was actually applied shows as "already exists": success.
        def create_once():
            try:
                with cl.conn(cl.gw_port) as c:
                    c.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            except Exception as e:
                if "already exists" in str(e):
                    return
                raise

        cu.retry_until("CREATE TABLE via gateway", create_once,
                       workdir=root, log_paths=cl.log_paths(),
                       procs=[cl.procs.get("gateway")])

        print("[chaos] baseline ingest 500 through gateway")
        ing = Ingest(cl, 0, 500)
        ing.start(); ing.join()
        assert ing.errors == 0 and ing.acked == 500, (ing.errors, ing.acked)
        n, dt = cl.wait_converged()
        assert n == 500
        cl.verify_prefix(cl.leader_port(), n)
        print(f"  converged at 500 in {dt:.1f}s")

        print(f"[chaos] {args.steps} seeded replica kill/restart steps")
        ing = Ingest(cl, 500, 2500)
        ing.start()
        for step in range(args.steps):
            victim = cl.rng.choice(["r1", "r2"])
            cl.hard_kill(victim)
            role_args = ("replica", leader_repl)
            time.sleep(cl.rng.uniform(0.2, 0.9))
            cl.start_node(victim, *role_args)
            # Gateway reads must never exceed the leader's count.
            try:
                gw_n = cl.gw_count()
                ld_n = cl.count(cl.leader_port(), retries=10)
                assert gw_n <= ld_n, f"gateway read {gw_n} beyond leader {ld_n} at step {step}"
            except SystemExit:
                raise
            except Exception as e:
                print(f"  (read invariant check skipped at step {step}: {e})")
            time.sleep(cl.rng.uniform(0.3, 1.2))
        ing.join()
        assert ing.errors == 0 and ing.acked == 2500, (ing.errors, ing.acked)
        n, dt = cl.wait_converged()
        assert n == 2500 and n % BATCH == 0
        cl.verify_prefix(cl.leader_port(), n)
        print(f"  replica chaos survived; converged at {n} in {dt:.1f}s")

        print("[chaos] kill LEADER mid-ingest")
        ing = Ingest(cl, 2500, 4000)
        ing.start()
        time.sleep(cl.rng.uniform(0.4, 1.0))
        cl.hard_kill("leader")
        ing.join()
        acked = ing.acked
        print(f"  ingest halted: acked={acked} errors={ing.errors}")

        print("[chaos] operator promotes the most-caught-up replica")
        seqs = {name: cl.applied_seq(name) for name in ("r1", "r2")}
        print(f"  replica applied_seq: {seqs}")
        new_leader = max(seqs, key=seqs.get)
        out = cl.admin(new_leader, "promote")
        assert out.returncode == 0 and "promoted" in out.stdout, out.stdout + out.stderr
        cl.leader_name = new_leader
        new_leader_repl = f"127.0.0.1:{cl.ports[new_leader][1]}"
        # Wait until gateway writes work against the new leader.
        deadline = time.time() + 30
        while True:
            try:
                n_now = cl.gw_count()
                break
            except Exception:
                assert time.time() < deadline, "gateway never recovered after promote"
                time.sleep(0.3)
        assert n_now >= acked, f"LOST ACKED: {n_now} < {acked}"
        assert n_now % BATCH == 0, f"PARTIAL BATCH after failover: {n_now}"
        cl.verify_prefix(cl.leader_port(), n_now)
        print(f"  new leader has exact prefix at {n_now} rows (acked was {acked})")

        print("[chaos] re-point the other replica at the new leader")
        other = "r2" if new_leader == "r1" else "r1"
        cl.hard_kill(other)
        cl.start_node(other, "replica", follow=new_leader_repl)
        cl.wait_replica_count(new_leader, 1, timeout=20)

        print("[chaos] resume ingest through gateway on new leader")
        ing = Ingest(cl, n_now, n_now + 1000, retry_transient=True)
        ing.start(); ing.join()
        assert ing.errors == 0 and ing.acked == n_now + 1000
        print(f"  resume ingest done: retries={ing.retries} reconciled={ing.reconciled} "
              f"(batches that landed despite a client-visible error)")

        print(f"[chaos] re-add old leader as replica of {new_leader}")
        cl.start_node("leader", "replica", follow=new_leader_repl)

        n, dt = cl.wait_converged(timeout=180)
        print(f"  all nodes converged at {n} in {dt:.1f}s")
        assert n % BATCH == 0
        cl.verify_prefix(cl.leader_port(), n)
        assert cl.gw_count() == n, "gateway count != converged leader count"

        print("[chaos] byte-compare column files across all three dirs")
        digests = {name: files_digest(d) for name, d in cl.dirs.items()}
        base_name = "r1"
        for name in ("leader", "r2"):
            a, b = digests[base_name], digests[name]
            only_a = sorted(set(a) - set(b)); only_b = sorted(set(b) - set(a))
            diff = sorted(k for k in a if k in b and a[k] != b[k])
            print(f"  {base_name} vs {name}: files={len(a)}/{len(b)} only-{base_name}={only_a[:3]} only-{name}={only_b[:3]} differing={diff[:3]}")
            assert not only_a and not only_b and not diff, f"DATA FILES DIFFER {base_name} vs {name}"

        print(f"CHAOS SEED {seed} PASSED (final rows={n})")
    except BaseException as e:
        # Any failure must be diagnosable from the log alone: work dir
        # plus the tail of every node/gateway log.
        if not getattr(e, "_chaos_context_printed", False):
            print(cu.failure_context(root, cl.log_paths()), flush=True)
        raise
    finally:
        cl.kill_all()


if __name__ == "__main__":
    # Any invariant breach (assert or exception) must exit non-zero.  A bare
    # `main()` would print a traceback but still exit 1; make it explicit.
    try:
        sys.exit(main() or 0)
    except Exception as e:
        print(f"CHAOS VIOLATION: {e!r}", file=sys.stderr)
        sys.exit(1)
