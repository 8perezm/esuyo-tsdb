#!/usr/bin/env python3
"""Real-process cluster failover chaos under a mixed statement workload.

Drives INSERT, COPY, DELETE (unclustered tables), ALTER TABLE, DROP/RENAME
and serial inserts at real esuyo-server processes while applying seeded
leader kills, follower restarts, network-style disconnects and (manual
mode) operator promotions.  Every statement is recorded in a *client
history* with one of three outcomes:

  acked    - the server returned success (effect must be on every node)
  rejected - the server returned a deterministic SQL error (effect must
             be absent on every node)
  unknown  - connection dropped / not-leader / serialization failure
             (effect may be present or absent, but must be identical on
             every node once the cluster has healed)

At the end all nodes are restarted, the cluster is allowed to converge,
and the following invariants are checked:

  * every node has the same applied_seq / commit_index / WAL tail and the
    same query results (no node stuck or diverged);
  * every acked statement's effect is present on every node;
  * every rejected statement's effect is absent on every node;
  * no resurrected rows (an acked DELETE target never comes back);
  * no duplicate serial values, and every acked serial value present.

CLUSTER BY tables are exercised only to *report* sealing problems: a
mismatch there is printed under "CLUSTER BY observations" and does not
fail the run (a separate worker is changing sealing replication).

Two modes:

  raft    - 3 Raft nodes (ids 1..3) with an asyncio TCP nemesis on each
            directed raft edge; leader changes are automatic.
  manual  - 1 manual leader + 2 replicas (--ack-mode replicas=1);
            SIGSTOP/SIGCONT simulates a network hang and `admin promote`
            performs operator failover.

Usage (Linux):
  ESUYO_BIN=/path/to/release PYTHONPATH=~/bench/pyclient \
  python3 scripts/failover_chaos.py --mode raft --seed 1 --steps 10
"""
import argparse
import datetime
import os
import pathlib
import random
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time

import psycopg

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from raft_nemesis import Nemesis  # noqa: E402

ROOT = pathlib.Path(__file__).resolve().parent.parent
BASE = datetime.datetime(2026, 12, 11, 0, 0, 0)
BATCH = 25
N_DEL = 400
N_DROP = 16
N_RENAME = 16

ALL = []          # client history
ANOMALIES = []    # invariant failures for this seed
CL_OBS = []       # CLUSTER BY observations (report only)
PRINT_LOCK = threading.Lock()


def log(msg):
    with PRINT_LOCK:
        print(msg, flush=True)


def fail(msg):
    ANOMALIES.append(msg)
    log(f"  FAIL: {msg}")


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def row(ts_id, sym, px):
    ts = BASE + datetime.timedelta(seconds=ts_id * 20000)
    return (ts.strftime("%Y-%m-%d %H:%M:%S.") + f"{(ts_id * 13) % 1000:03d}", sym, px)


def ins_values(ids):
    vals = []
    for i in ids:
        # ids are unique across the whole run but timestamps must stay
        # inside the engine's supported range, so fold the id into a
        # bounded cycle (rows are distinguished by the id column).
        t, s, p = row(i % 4000, f"S{i % 20:02d}", (i * 7919 % 100000) / 100.0)
        vals.append(f"({i},'{t}','{s}',{p})")
    return ",".join(vals)


def cl_values(ids):
    vals = []
    for i in ids:
        t, s, p = row(i % 4000, f"S{i % 20:02d}", (i * 7919 % 100000) / 100.0)
        vals.append(f"('{t}','{s}',{i % 7},{p})")
    return ",".join(vals)


class Node:
    def __init__(self, name, pg, repl=None, raft=None):
        self.name = name
        self.pg = pg
        self.repl = repl
        self.raft = raft
        self.role = None       # manual mode: leader / replica (changes on promote)
        self.proc = None
        self.log_file = None
        self.stopped = False  # SIGSTOP simulated network hang


class Cluster:
    def __init__(self, mode, seed, work, bindir):
        self.mode = mode
        self.seed = seed
        self.rng = random.Random(seed)
        self.work = work
        self.exe = str(bindir / "esuyo-server")
        self.sec = work / "secret.txt"
        self.sec.write_text(f"failover-chaos-secret-{seed}\n")
        self.nodes = {}
        self.nem = Nemesis()
        self.leader = None       # manual mode: current leader node name
        self.gateway = None
        self.stopped = False

    # -- ports ------------------------------------------------------------
    def alloc(self):
        used = set()

        def p():
            while True:
                x = free_port()
                if x not in used:
                    used.add(x)
                    return x

        if self.mode == "raft":
            for i in (1, 2, 3):
                self.nodes[i] = Node(f"node{i}", p(), p(), p())
        else:
            self.leader = "leader"
            for name in ("leader", "r1", "r2"):
                self.nodes[name] = Node(name, p(), p())
                self.nodes[name].role = "leader" if name == "leader" else "replica"
            self.gw_port = p()
        log(f"  ports: " + ", ".join(
            f"{n.name}:pg={n.pg}"
            + (f",raft={n.raft}" if n.raft else "")
            + (f",repl={n.repl}" if n.repl else "")
            for n in self.nodes.values()
        ))

    # -- process management ------------------------------------------------
    def _popen(self, args, name):
        logf = open(self.work / f"{name}.log", "ab")
        proc = subprocess.Popen(args, stdout=logf, stderr=logf, start_new_session=True)
        return proc, logf

    def _args(self, n):
        args = [
            self.exe,
            "--data-dir", str(self.work / f"d-{n.name}"),
            "--listen", f"127.0.0.1:{n.pg}",
            "--auth", "trust",
            "--cluster-secret-file", str(self.sec),
        ]
        if self.mode == "raft":
            nid = n.name[4:]
            args += [
                "--raft-read-mode", "readindex",
                "--raft-id", nid,
                "--raft-listen", f"127.0.0.1:{n.raft}",
                "--raft-election-timeout-ms", "800-1600",
                "--raft-heartbeat-ms", "150",
            ]
            for i in (1, 2, 3):
                args += [
                    "--raft-peer",
                    f"{i}=127.0.0.1:{self.nodes[i].pg}@127.0.0.1:{self.nodes[i].raft}",
                ]
            for i in (1, 2, 3):
                if i != int(nid):
                    args += [
                        "--raft-proxy-peer",
                        f"{i}={self.nem.listen_addr(f'{nid}->{i}')}",
                    ]
        else:
            args += [
                "--role", n.role,
                "--repl-listen", f"127.0.0.1:{n.repl}",
                "--ack-mode", "replicas=1",
                "--ack-timeout-ms", "10000",
            ]
            if n.role == "replica":
                args += ["--follow", f"127.0.0.1:{self.nodes[self.leader].repl}"]
        return args

    def start(self):
        if self.mode == "raft":
            for src in (1, 2, 3):
                for dst in (1, 2, 3):
                    if src != dst:
                        self.nem.add_edge(
                            f"{src}->{dst}", "127.0.0.1", 0,
                            "127.0.0.1", self.nodes[dst].raft,
                        )
            self.nem.start()
        for n in self.nodes.values():
            self.start_node(n)
        self.wait_all_pg()
        if self.mode == "manual":
            self.leader = "leader"
            self.wait_replica_count("leader", 1, timeout=20)

    def start_node(self, n):
        args = self._args(n)
        n.proc, n.log_file = self._popen(args, n.name)
        log(f"  started {n.name} pid={n.proc.pid}")
        self.wait_pg(n, proc=n.proc)

    def wait_pg(self, n, proc=None, timeout=30):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if proc is not None and proc.poll() is not None:
                tail = (self.work / f"{n.name}.log").read_text(errors="replace")[-1200:]
                raise RuntimeError(
                    f"{n.name} exited ({proc.returncode}) before listening on {n.pg}\n{tail}"
                )
            try:
                psycopg.connect(
                    f"host=127.0.0.1 port={n.pg} user=esuyo dbname=esuyo connect_timeout=2",
                    autocommit=True,
                ).close()
                return
            except Exception:
                time.sleep(0.2)
        raise RuntimeError(f"{n.name} did not come up on port {n.pg}")

    def wait_all_pg(self, timeout=30):
        for n in self.nodes.values():
            if self.alive(n):
                self.wait_pg(n, timeout=timeout)

    def alive(self, n):
        return n.proc is not None and n.proc.poll() is None and not n.stopped

    def kill(self, n):
        if n.proc is None or n.proc.poll() is not None:
            return
        os.killpg(os.getpgid(n.proc.pid), signal.SIGKILL)
        n.proc.wait()
        log(f"  killed {n.name}")

    def hang(self, n):
        if not self.alive(n):
            return
        os.kill(n.proc.pid, signal.SIGSTOP)
        n.stopped = True
        log(f"  hung (SIGSTOP) {n.name}")

    def unhang(self, n):
        if n.stopped and n.proc is not None and n.proc.poll() is None:
            os.kill(n.proc.pid, signal.SIGCONT)
            n.stopped = False
            log(f"  unhung (SIGCONT) {n.name}")

    def kill_all(self):
        for n in self.nodes.values():
            self.unhang(n)
            self.kill(n)
        try:
            self.nem.stop()
        except Exception:
            pass

    # -- admin / status ----------------------------------------------------
    def status(self, n):
        addr = n.raft if self.mode == "raft" else n.repl
        cmd = [
            self.exe, "admin", "--addr", f"127.0.0.1:{addr}", "status",
            "--cluster-secret-file", str(self.sec),
        ]
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        rows = {}
        for line in out.stdout.splitlines():
            if "=" in line:
                k, _, v = line.partition("=")
                rows[k.strip()] = v.strip()
        return rows

    def admin(self, n, op, arg=None):
        cmd = [
            self.exe, "admin", "--addr", f"127.0.0.1:{n.repl}", op,
            "--cluster-secret-file", str(self.sec),
        ]
        if arg:
            cmd.insert(4, arg)
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        return out

    def wait_replica_count(self, name, minimum, timeout=20):
        deadline = time.time() + timeout
        last = 0
        while time.time() < deadline:
            try:
                last = int(self.status(self.nodes[name]).get("replica_count", "0") or 0)
            except Exception:
                pass
            if last >= minimum:
                return last
            time.sleep(0.3)
        log(f"  WARNING: {name} replica_count={last} (wanted >= {minimum})")
        return last

    def wait_leader(self, timeout=30, exclude=()):
        if self.mode == "manual":
            return self.leader
        deadline = time.time() + timeout
        while time.time() < deadline:
            for i in (1, 2, 3):
                if i in exclude or not self.alive(self.nodes[i]):
                    continue
                try:
                    if self.status(self.nodes[i]).get("raft_state") == "leader":
                        return i
                except Exception:
                    pass
            time.sleep(0.25)
        return None

    def current_writer(self):
        """Node object that accepts writes right now."""
        if self.mode == "manual":
            return self.nodes[self.leader]
        lid = self.wait_leader(timeout=8)
        return self.nodes[lid] if lid is not None else None

    # -- SQL ----------------------------------------------------------------
    def conn(self, n):
        return psycopg.connect(
            f"host=127.0.0.1 port={n.pg} user=esuyo dbname=esuyo connect_timeout=4",
            autocommit=True,
        )

    def query(self, n, sql, timeout=20):
        with self.conn(n) as c:
            cur = c.execute(sql)
            return cur.fetchall() if cur.description else []


class Workload(threading.Thread):
    def __init__(self, cl, steps_ops):
        super().__init__(daemon=True)
        self.cl = cl
        self.seed = cl.seed
        self.rng = random.Random(cl.seed * 7919 + 13)
        self.n_ops = steps_ops
        self.stop_flag = threading.Event()
        self.error = None
        self.ins_next = 1
        self.cp_next = 1_000_000
        self.del_left = list(range(1, N_DEL + 1))
        self.serial_n = 0
        self.ddl_col = 0
        self.drop_n = 0
        self.rename_n = 0
        self.cl_n = 2_000_000

    def stop(self):
        self.stop_flag.set()

    def record(self, op, detail, outcome, err=""):
        ALL.append({
            "i": len(ALL), "op": op, "detail": detail,
            "outcome": outcome, "err": err,
        })
        if outcome != "acked":
            log(f"    stmt {op} {outcome}: {err[:160]}")

    @staticmethod
    def classify(exc):
        """Return 'unknown' for not-leader / serialization / transport
        failures and 'rejected' for deterministic SQL errors."""
        code = getattr(exc, "sqlstate", None)
        msg = str(exc)
        if code in ("25006", "40001", "08000", "08003", "08006", "08007"):
            return "unknown", msg
        if isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError)):
            return "unknown", msg
        if "not leader" in msg.lower() or "outcome unknown" in msg.lower():
            return "unknown", msg
        return "rejected", msg

    def execute(self, n, fn):
        """Run a callable on a fresh connection to node n; return
        (outcome, value, error)."""
        c = None
        try:
            c = self.cl.conn(n)
            with c:
                val = fn(c)
            return "acked", val, ""
        except Exception as e:
            outcome, msg = self.classify(e)
            return outcome, None, msg
        finally:
            try:
                if c is not None and not c.closed:
                    c.close()
            except Exception:
                pass

    def run(self):
        try:
            ops = self.plan()
            for op, detail, fn in ops:
                if self.stop_flag.is_set():
                    return
                n = self.cl.current_writer()
                if n is None:
                    outcome, val, err = "unknown", None, "no leader"
                else:
                    outcome, val, err = self.execute(n, fn)
                if op == "serial":
                    if val is not None:
                        detail["ids"] = [val]
                    elif outcome == "acked":
                        fail(f"serial INSERT acked but RETURNING gave no id at stmt {len(ALL)}")
                self.record(op, detail, outcome, err)
                time.sleep(self.rng.uniform(0.15, 0.40))
        except Exception as e:
            import traceback
            self.error = f"{e!r}\n{traceback.format_exc()}"
            log(f"  workload thread crashed: {self.error}")

    def plan(self):
        """Build a deterministic, seed-shuffled statement stream."""
        ops = []
        kinds = []
        for _ in range(self.n_ops):
            kinds.append(self.rng.choice(
                ["insert", "insert", "copy", "delete", "serial", "serial",
                 "alter", "drop", "rename", "cl_insert"]
            ))
        for k in kinds:
            if k == "insert":
                ids = list(range(self.ins_next, self.ins_next + BATCH))
                self.ins_next += BATCH
                sql = "INSERT INTO ins VALUES " + ins_values(ids)
                ops.append((k, {"ids": ids}, lambda c, s=sql: c.execute(s)))
            elif k == "copy":
                ids = list(range(self.cp_next, self.cp_next + BATCH))
                self.cp_next += BATCH
                lines = "".join(
                    f"{i}\t{t}\tS{i % 20:02d}\t{p}\n"
                    for i in ids
                    for t, _s, p in [row(i % 4000, f"S{i % 20:02d}", (i * 7919 % 100000) / 100.0)]
                )
                def do_copy(c, lines=lines):
                    with c.cursor() as cur:
                        with cur.copy("COPY cp FROM STDIN") as cp:
                            cp.write(lines)
                ops.append((k, {"ids": ids}, do_copy))
            elif k == "delete":
                if not self.del_left:
                    # nothing left to delete: a deterministic no-opDELETE
                    ops.append((k, {"id": -1, "noop": True},
                                lambda c: c.execute("DELETE FROM del WHERE id = -1")))
                    continue
                idx = self.rng.randrange(len(self.del_left))
                target = self.del_left.pop(idx)
                ops.append((k, {"id": target},
                            lambda c, x=target: c.execute(f"DELETE FROM del WHERE id = {x}")))
            elif k == "serial":
                self.serial_n += 1
                tag = f"T{self.seed:04d}_{self.serial_n:05d}"
                if self.cl.mode == "raft":
                    # serial columns are unsupported in Raft mode; use
                    # explicit unique ids so the duplicate/lost-value
                    # checks still exercise the same replication path.
                    sql = (f"INSERT INTO seq (id, tag) VALUES "
                           f"({3_000_000 + self.serial_n}, '{tag}') RETURNING id")
                else:
                    sql = f"INSERT INTO seq (tag) VALUES ('{tag}') RETURNING id"
                def do_serial(c, s=sql):
                    cur = c.execute(s)
                    r = cur.fetchone()
                    if not r or r[0] is None:
                        return None
                    return int(r[0])
                ops.append((k, {"tag": tag}, do_serial))
            elif k == "alter":
                self.ddl_col += 1
                col = f"c{self.ddl_col}"
                ops.append((k, {"col": col},
                            lambda c, x=col: c.execute(f"ALTER TABLE ddl ADD COLUMN {x} LONG")))
            elif k == "drop":
                if self.drop_n >= N_DROP:
                    continue
                name = f"dropme{self.drop_n}"
                self.drop_n += 1
                ops.append((k, {"table": name},
                            lambda c, x=name: c.execute(f"DROP TABLE {x}")))
            elif k == "rename":
                if self.rename_n >= N_RENAME:
                    continue
                old = f"rn{self.rename_n}"
                new = f"rn{self.rename_n}_new"
                self.rename_n += 1
                ops.append((k, {"old": old, "new": new},
                            lambda c, a=old, b=new: c.execute(f"ALTER TABLE {a} RENAME TO {b}")))
            elif k == "cl_insert":
                ids = list(range(self.cl_n, self.cl_n + BATCH))
                self.cl_n += BATCH
                sql = "INSERT INTO cl VALUES " + cl_values(ids)
                ops.append((k, {"ids": ids}, lambda c, s=sql: c.execute(s)))
        return ops


class Chaos(threading.Thread):
    def __init__(self, cl, steps):
        super().__init__(daemon=True)
        self.cl = cl
        self.rng = random.Random(cl.seed * 104729 + 7)
        self.steps = steps
        self.stop_flag = threading.Event()
        self.error = None

    def stop(self):
        self.stop_flag.set()

    def sleep(self):
        end = time.time() + self.rng.uniform(1.5, 3.5)
        while time.time() < end and not self.stop_flag.is_set():
            time.sleep(0.05)

    def run(self):
        try:
            for step in range(self.steps):
                if self.stop_flag.is_set():
                    return
                kind = self.rng.choice(
                    ["leader_kill", "follower_kill", "partition", "hang", "full_restart"]
                    if self.cl.mode == "raft" else
                    ["leader_kill", "follower_kill", "hang", "full_restart"]
                )
                log(f"  chaos[{step}] {kind}")
                getattr(self, kind)()
                self.sleep()
        except Exception as e:
            import traceback
            self.error = f"{e!r}\n{traceback.format_exc()}"
            log(f"  chaos thread crashed: {self.error}")

    def leader_kill(self):
        cl = self.cl
        lid = cl.wait_leader(timeout=10)
        if lid is None:
            return
        victim = cl.nodes[lid]
        cl.kill(victim)
        if cl.mode == "manual":
            # promote the most-caught-up surviving replica, then re-point
            # every other node at it (roles are tracked per node so a
            # restart always rebuilds the right --role/--follow).
            candidates = [name for name in ("r1", "r2")
                          if name != lid and cl.alive(cl.nodes[name])]
            if not candidates:
                return
            seqs = {}
            for name in candidates:
                try:
                    seqs[name] = int(cl.status(cl.nodes[name]).get("applied_seq", "0") or 0)
                except Exception:
                    seqs[name] = 0
            new = max(seqs, key=seqs.get)
            out = cl.admin(cl.nodes[new], "promote")
            log(f"  promoted {new}: {out.stdout.strip()[:120]} {out.stderr.strip()[:80]}")
            for name in cl.nodes:
                cl.nodes[name].role = "leader" if name == new else "replica"
            cl.leader = new
            for name in cl.nodes:
                if name == new:
                    continue
                node = cl.nodes[name]
                if cl.alive(node):
                    cl.kill(node)
                cl.start_node(node)
            cl.wait_replica_count(new, 1, timeout=20)
        else:
            time.sleep(self.rng.uniform(1.0, 2.5))
            cl.start_node(victim)
            cl.wait_leader(timeout=20, exclude=())

    def follower_kill(self):
        cl = self.cl
        lid = cl.wait_leader(timeout=10)
        candidates = [i for i in cl.nodes if i != lid]
        if not candidates:
            return
        victim = cl.rng.choice(candidates)
        n = cl.nodes[victim]
        cl.kill(n)
        time.sleep(self.rng.uniform(0.5, 1.5))
        cl.start_node(n)
        cl.wait_leader(timeout=20)

    def partition(self):
        cl = self.cl
        if cl.mode != "raft":
            return
        lid = cl.wait_leader(timeout=10)
        if lid is None:
            return
        cl.nem.partition(lid, (1, 2, 3))
        time.sleep(self.rng.uniform(2.0, 4.0))
        cl.nem.heal_all()
        cl.wait_leader(timeout=20)

    def hang(self):
        cl = self.cl
        lid = cl.wait_leader(timeout=10)
        candidates = [i for i in cl.nodes if i != lid]
        if not candidates:
            return
        victim = cl.rng.choice(candidates)
        n = cl.nodes[victim]
        cl.hang(n)
        time.sleep(self.rng.uniform(1.5, 3.0))
        cl.unhang(n)
        time.sleep(0.5)

    def full_restart(self):
        cl = self.cl
        for n in cl.nodes.values():
            cl.kill(n)
        time.sleep(0.5)
        for n in cl.nodes.values():
            cl.start_node(n)
        cl.wait_leader(timeout=30)
        if cl.mode == "manual":
            cl.wait_replica_count(cl.leader, 1, timeout=20)


# ---------------------------------------------------------------------------
# Setup + verification
# ---------------------------------------------------------------------------

def setup_statements(mode):
    seq_def = "id SERIAL, tag SYMBOL" if mode == "manual" else "id LONG, tag SYMBOL"
    return [
        "CREATE TABLE ins (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        "CREATE TABLE del (id LONG, ts TIMESTAMP, sym SYMBOL)",
        f"CREATE TABLE seq ({seq_def})",
        "CREATE TABLE cp (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        "CREATE TABLE ddl (id LONG)",
        "CREATE TABLE cl (ts TIMESTAMP, sym SYMBOL, n LONG, px DOUBLE) CLUSTER BY (sym)",
    ] + [f"CREATE TABLE dropme{i} (id LONG)" for i in range(N_DROP)] \
      + [f"CREATE TABLE rn{i} (id LONG)" for i in range(N_RENAME)]


def setup(cl):
    n = cl.current_writer()
    if n is None:
        n = cl.nodes[1] if cl.mode == "raft" else cl.nodes["leader"]
    for sql in setup_statements(cl.mode):
        try:
            with cl.conn(n) as c:
                c.execute(sql)
        except Exception as e:
            if "already exists" not in str(e).lower():
                raise
    # pre-load the DELETE target table (acked before chaos starts)
    ids = list(range(1, N_DEL + 1))
    for lo in range(0, len(ids), BATCH):
        batch = ids[lo:lo + BATCH]
        vals = ",".join(
            f"({i},'{row(i,'S',i)[0]}','S{i % 20:02d}')" for i in batch
        )
        for _ in range(30):
            try:
                with cl.conn(n) as c:
                    c.execute(f"INSERT INTO del VALUES {vals}")
                break
            except Exception as e:
                log(f"  setup del batch retry: {e}")
                time.sleep(0.5)
        else:
            raise RuntimeError("setup del insert never succeeded")
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            if int(cl.query(n, "SELECT count(*) FROM del")[0][0]) == N_DEL:
                return
        except Exception:
            pass
        time.sleep(0.3)
    raise RuntimeError("setup del rows never converged")


def collect(cl, n):
    """Deterministic snapshot of every table we care about on one node."""
    def q(sql):
        try:
            return sorted(cl.query(n, sql))
        except Exception as e:
            return [("ERROR", str(e))]

    snap = {
        "ins": q("SELECT id FROM ins"),
        "del": q("SELECT id FROM del"),
        "cp": q("SELECT id FROM cp"),
        "seq": q("SELECT id, tag FROM seq"),
        "ddl_cols": q(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_name = 'ddl'"
        ),
        "dropme": q(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_name LIKE 'dropme%'"
        ),
        "rn": q(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_name LIKE 'rn%'"
        ),
        "cl": q("SELECT n FROM cl"),
    }
    try:
        snap["status"] = cl.status(n)
    except Exception as e:
        snap["status"] = {"error": str(e)}
    return snap


def converge(cl, timeout=90):
    """Restart every node, wait until all report equal applied_seq and
    equal WAL tail, then return snapshots keyed by node name."""
    for n in cl.nodes.values():
        cl.unhang(n)
        if n.proc is None or n.proc.poll() is not None:
            cl.start_node(n)
    cl.wait_all_pg(timeout=30)
    deadline = time.time() + timeout
    snaps = {}
    while time.time() < deadline:
        try:
            snaps = {name: collect(cl, n) for name, n in cl.nodes.items()}
            apps = {
                name: int(s["status"].get("applied_seq", "-1") or -1)
                for name, s in snaps.items()
            }
            tails = {
                name: s["status"].get("wal_last_seq", "-1")
                for name, s in snaps.items()
            }
            if len(set(apps.values())) == 1 and len(set(tails.values())) == 1 \
                    and min(apps.values()) >= 0:
                # one more read after a short quiet period to catch late
                # application of an in-flight statement
                time.sleep(1.0)
                snaps = {name: collect(cl, n) for name, n in cl.nodes.items()}
                return snaps
        except Exception:
            pass
        time.sleep(0.5)
    fail(f"cluster did not converge within {timeout}s; last={snaps}")
    return snaps


def verify(cl):
    snaps = converge(cl)
    if not snaps:
        return
    names = list(snaps)
    ref = snaps[names[0]]

    # 1. all nodes identical (excluding the volatile status block, which
    #    is checked separately for the consensus fields)
    for name in names[1:]:
        for key in ("ins", "del", "cp", "seq", "ddl_cols", "dropme", "rn"):
            if snaps[name][key] != ref[key]:
                fail(f"DIVERGENCE {key}: node{names[0]} vs {name}: "
                     f"{len(ref[key])} vs {len(snaps[name][key])} entries")

    # 2. consensus state
    for name, s in snaps.items():
        st = s["status"]
        if cl.mode == "raft":
            if st.get("raft_state") not in ("leader", "follower"):
                fail(f"node {name} raft_state={st.get('raft_state')!r} (stuck/failed)")
            if st.get("raft_failed"):
                fail(f"node {name} raft_failed={st['raft_failed']}")
        apps = [int(x["status"].get("applied_seq", "-1") or -1) for x in snaps.values()]
        commits = [x["status"].get("commit_index", "") for x in snaps.values()]
        if len(set(apps)) != 1:
            fail(f"applied_seq differs across nodes: {apps}")
        if cl.mode == "raft" and any(c == "" for c in commits):
            fail(f"missing commit_index: {commits}")
        if len(set(commits)) != 1:
            fail(f"commit_index differs across nodes: {commits}")

    # 3. client history checks, applied against EVERY node
    for name in names:
        s = snaps[name]
        ins_ids = {r[0] for r in s["ins"] if r and isinstance(r[0], int)}
        cp_ids = {r[0] for r in s["cp"] if r and isinstance(r[0], int)}
        del_ids = {r[0] for r in s["del"] if r and isinstance(r[0], int)}
        cols = {r[0] for r in s["ddl_cols"]}
        tables = {r[0] for r in s["dropme"] + s["rn"]}
        seq_rows = [r for r in s["seq"] if r and isinstance(r[0], int)]
        seq_ids = [r[0] for r in seq_rows]
        if len(seq_ids) != len(set(seq_ids)):
            fail(f"DUPLICATE SERIAL VALUES on {name}")
        for h in ALL:
            op, d, outcome = h["op"], h["detail"], h["outcome"]
            if op == "insert":
                ids = set(d["ids"])
                if outcome == "acked" and not ids <= ins_ids:
                    fail(f"LOST ACKED insert {d['ids']} on {name}")
                if outcome == "rejected" and ids & ins_ids:
                    fail(f"REJECTED insert present {d['ids']} on {name}")
            elif op == "copy":
                ids = set(d["ids"])
                if outcome == "acked" and not ids <= cp_ids:
                    fail(f"LOST ACKED copy {d['ids']} on {name}")
                if outcome == "rejected" and ids & cp_ids:
                    fail(f"REJECTED copy present {d['ids']} on {name}")
            elif op == "delete" and not d.get("noop"):
                x = d["id"]
                if outcome == "acked" and x in del_ids:
                    fail(f"RESURRECTED ROW: acked DELETE {x} still present on {name}")
                if outcome == "rejected" and x not in del_ids:
                    fail(f"REJECTED delete removed row {x} on {name}")
            elif op == "serial" and outcome == "acked":
                ids = set(d.get("ids", []))
                if ids and not ids <= set(seq_ids):
                    fail(f"LOST ACKED serial {ids} on {name}")
            elif op == "alter":
                col = d["col"]
                if outcome == "acked" and col not in cols:
                    fail(f"LOST ACKED ALTER column {col} on {name}")
                if outcome == "rejected" and col in cols:
                    fail(f"REJECTED ALTER column {col} present on {name}")
            elif op == "drop":
                t = d["table"]
                if outcome == "acked" and t in tables:
                    fail(f"REJECTED? acked DROP {t} still present on {name}")
                if outcome == "rejected" and t not in tables:
                    fail(f"REJECTED DROP {t} absent on {name}")
            elif op == "rename":
                old, new = d["old"], d["new"]
                if outcome == "acked" and (new not in tables or old in tables):
                    fail(f"LOST ACKED RENAME {old}->{new} on {name}")
                if outcome == "rejected" and (old not in tables or new in tables):
                    fail(f"REJECTED RENAME {old}->{new} applied on {name}")

    # 4. CLUSTER BY observations (report only, never fail)
    ref_cl = ref["cl"]
    for name in names[1:]:
        if snaps[name]["cl"] != ref_cl:
            CL_OBS.append(f"CLUSTER BY row set differs node{names[0]} vs {name}")
    for h in ALL:
        if h["op"] == "cl_insert" and h["outcome"] == "unknown":
            CL_OBS.append(f"CLUSTER BY insert outcome-unknown at stmt {h['i']}")


def run_seed(mode, seed, steps, ops, bindir, keep):
    ALL.clear()
    ANOMALIES.clear()
    CL_OBS.clear()
    work = ROOT / "work" / f"failover-{mode}-s{seed}"
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True)
    cl = Cluster(mode, seed, work, bindir)
    cl.alloc()
    wl = Workload(cl, ops)
    ch = Chaos(cl, steps)
    log(f"=== failover_chaos mode={mode} seed={seed} steps={steps} ops={ops} ===")
    try:
        cl.start()
        setup(cl)
        wl.start()
        ch.start()
        ch.join(timeout=steps * 12 + 120)
        if ch.is_alive():
            ch.stop()
            ch.join(timeout=20)
            fail("chaos thread did not finish")
        if ch.error:
            fail(f"chaos thread crashed: {ch.error}")
        wl.join(timeout=180)
        if wl.is_alive():
            wl.stop()
            wl.join(timeout=20)
            fail("workload thread did not finish")
        if wl.error:
            fail(f"workload thread crashed: {wl.error}")
        if len(ALL) < max(1, ops // 2):
            fail(f"only {len(ALL)} statements executed (wanted >= {max(1, ops // 2)})")
        time.sleep(2.0)
        verify(cl)
        counts = {}
        by_op = {}
        for h in ALL:
            counts[h["outcome"]] = counts.get(h["outcome"], 0) + 1
            k = (h["op"], h["outcome"])
            by_op[k] = by_op.get(k, 0) + 1
        log(f"  history: {counts}")
        log("  by op: " + ", ".join(
            f"{op}/{oc}={n}" for (op, oc), n in sorted(by_op.items())
        ))
        if CL_OBS:
            log("  CLUSTER BY observations (report only):")
            for o in CL_OBS[:10]:
                log(f"    {o}")
        if ANOMALIES:
            log(f"SEED {seed} FAILED ({len(ANOMALIES)} anomalies):")
            for a in ANOMALIES[:20]:
                log(f"  - {a}")
            return 1
        log(f"SEED {seed} PASSED ({len(ALL)} statements, final rows "
            f"ins/del/cp/seq checked on every node)")
        return 0
    except Exception as e:
        import traceback
        log(f"SEED {seed} ERROR: {e!r}\n{traceback.format_exc()}")
        return 2
    finally:
        ch.stop()
        wl.stop()
        cl.kill_all()
        if not keep:
            shutil.rmtree(work, ignore_errors=True)
        else:
            log(f"  work dir kept at {work}")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--mode", choices=("raft", "manual"), default="raft")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--seeds", default="", help="comma list or a..b range")
    ap.add_argument("--steps", type=int, default=10)
    ap.add_argument("--ops", type=int, default=60)
    ap.add_argument("--bindir", default=os.environ.get(
        "ESUYO_BIN", str(pathlib.Path.home() / "bench" / "wt-failover" / "target" / "release")))
    ap.add_argument("--keep", action="store_true")
    args = ap.parse_args()
    bindir = pathlib.Path(args.bindir)
    for exe in ("esuyo-server",):
        if not (bindir / exe).exists():
            raise SystemExit(f"missing binary {bindir / exe}")

    seeds = []
    if args.seeds:
        for part in args.seeds.split(","):
            if ".." in part:
                a, b = part.split("..")
                seeds.extend(range(int(a), int(b) + 1))
            else:
                seeds.append(int(part))
    else:
        seeds = [args.seed]

    failed = []
    for s in seeds:
        rc = run_seed(args.mode, s, args.steps, args.ops, bindir, args.keep)
        if rc:
            failed.append(s)
    log(f"\nSUMMARY mode={args.mode} seeds={seeds} failed={failed}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
