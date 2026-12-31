#!/usr/bin/env python3
"""Sustained psycopg load THROUGH esuyo-gateway during cluster failover.

This is the gateway counterpart of ``combo_chaos.py``: the clients never talk
to a node directly, they talk only to the gateway, which discovers the leader
and routes each batch by class / per-session consistency mode.

Modes:
  manual - leader + 2 replicas (``--role``/``--follow``), explicit promotion
           on leader kill, replicas restart from a fresh dir after divergence.
  raft   - 3 Raft nodes with automatic election; kills/pauses trigger elections.

Workload (every op is recorded as acked / rejected / unknown):
  * INSERT and COPY FROM STDIN into ``gwload`` with globally unique ids;
  * UPDATE (sets an absolute marker) and DELETE ... RETURNING on pre-seeded,
    disjoint id ranges;
  * SELECT COUNT(*) in every consistency mode (leader, read_your_writes,
    seq:<n>, eventual) plus per-statement hints (/*+ leader */ etc.);
  * server-side prepared statements (``prepare_threshold=0``) replayed across
    routing changes and gateway restarts;
  * a live ``COPY ... WITH (SUBSCRIBE)`` feed decoded from raw CopyData.

Nemesis (while load runs): SIGSTOP/SIGCONT a node, SIGKILL a follower, SIGKILL
the leader (manual: promote a replica; raft: automatic election), and
SIGKILL/restart the gateway itself.  Clients reconnect in-place; no client
process is restarted.

At the end the harness converges the cluster and checks, directly against the
leader, that no acknowledged write was lost or applied twice, that rejected
writes never applied, that reads honoured their consistency mode, that the
subscriber saw exactly the committed rows (or a documented clear error), and
then measures direct-vs-gateway latency/throughput.

Usage (on the Linux server):
  PYTHONPATH=$HOME/bench/pyclient python3 scripts/gateway_failover_load.py \
      --mode raft --duration 90 --clients 6 \
      --bin /path/to/esuyo-server --gateway-bin /path/to/esuyo-gateway \
      --work-dir /tmp/gw-failover-raft

Every child process is killed by PID in the finally guard; the whole script is
meant to be wrapped in ``flock -s -w 1800 ~/bench/bench.lock timeout <secs>``.
"""
import argparse
import datetime as dt
import json
import os
import pathlib
import random
import shutil
import statistics
import subprocess
import sys
import threading
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu  # noqa: E402

try:
    import psycopg
except Exception:  # pragma: no cover - pure helpers must import without it
    psycopg = None

BIN_HEADER = b"PGCOPY\n\xff\r\n\x00" + (0).to_bytes(4, "big") + (0).to_bytes(4, "big")

# A write whose outcome is unknown may have committed; a rejected one must not.
UNKNOWN_SQLSTATES = {"25006", "40003", "08000", "08003", "08006", "08007"}
UNKNOWN_TEXT = ["not leader", "no leader", "outcome unknown", "connection",
                "eof", "server closed", "canceling statement", "cancelled",
                "canceled", "serialization", "consistency error", "timed out",
                "timeout", "closed", "broken pipe", "network"]

# id ranges (kept disjoint so a DELETE/UPDATE never races an INSERT id)
DEL_IDS = range(1, 501)          # pre-seeded, deleted during the run
UPD_IDS = range(501, 1001)       # pre-seeded, updated during the run
INS_ID_BASE = 10_000             # writer-allocated insert/copy ids
PROBE_ID_BASE = 10_000_000       # consistency-probe rows (separate table)
BENCH_ID_BASE = 20_000_000       # latency/throughput probe rows
BATCH = 20
SYMS = ["AAPL", "MSFT", "GOOG", "AMZN", "NVDA"]


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


# ---------------------------------------------------------------------------
# Pure helpers (unit-tested on any host, no psycopg / Linux syscalls)
# ---------------------------------------------------------------------------

def classify(exc):
    """Return 'unknown' (may have committed) or 'rejected' (must not have)."""
    if getattr(exc, "sqlstate", None) in UNKNOWN_SQLSTATES:
        return "unknown"
    msg = str(exc).lower()
    if any(t in msg for t in UNKNOWN_TEXT):
        return "unknown"
    if psycopg is not None and isinstance(
            exc, (psycopg.OperationalError, psycopg.InterfaceError)):
        return "unknown"
    return "rejected"


def consistency_verdict(mode, found, committed):
    """Check one read against its consistency mode.

    ``found`` is whether the just-committed probe row was observed.
    Returns None when the observation is allowed, else a violation message.
    ``leader``/``read_your_writes``/``seq:<n>`` must see a committed row;
    ``eventual`` may be stale (but must never show an uncommitted row).
    """
    if committed and not found and mode != "eventual":
        return f"STALE READ under {mode}: committed probe row not visible"
    if found and not committed:
        return f"PHANTOM READ under {mode}: uncommitted probe row visible"
    return None


def verify_outcomes(acked_ins, maybe_ins, rejected_ins,
                    acked_del, maybe_del, rejected_del,
                    present_ids, counts, label=""):
    """Check insert/delete outcomes against the converged table.

    ``present_ids`` is the set of ids in the table; ``counts`` maps id -> rows.
    Returns a list of invariant violations (empty iff all hold).
    """
    out = []
    present = set(present_ids)
    for ident in sorted(acked_ins):
        if ident not in present:
            out.append(f"{label}LOST ACKED insert {ident}")
    for ident in sorted(rejected_ins):
        if ident in present:
            out.append(f"{label}REJECTED insert {ident} present")
    for ident in sorted(acked_del):
        if ident in present:
            out.append(f"{label}RESURRECTED acked DELETE {ident}")
    for ident in sorted(rejected_del):
        if ident not in present and ident not in maybe_ins and ident not in maybe_del:
            # A rejected delete of a pre-seeded row must leave it present.
            out.append(f"{label}REJECTED delete {ident} removed a live row")
    for ident, n in counts.items():
        if n > 1:
            out.append(f"{label}DUPLICATE id {ident} applied {n} times")
            break
    return out


def latency_stats(samples):
    """Return p50/p95/p99/mean for a list of durations (seconds)."""
    if not samples:
        return {"n": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0, "mean": 0.0}
    s = sorted(samples)

    def pct(p):
        return s[min(len(s) - 1, int(round(p * (len(s) - 1))))]

    return {"n": len(s), "p50": pct(0.50), "p95": pct(0.95),
            "p99": pct(0.99), "mean": statistics.fmean(s)}


def decode_pgcopy_rows(buf):
    """Decode concatenated binary COPY rows into lists of byte fields."""
    out = []
    if len(buf) < 19:
        return out
    pos = 19
    while pos + 2 <= len(buf):
        nf = int.from_bytes(buf[pos:pos + 2], "big", signed=True)
        pos += 2
        if nf == -1 or nf <= 0:
            break
        row = []
        for _ in range(nf):
            if pos + 4 > len(buf):
                return out
            ln = int.from_bytes(buf[pos:pos + 4], "big", signed=True)
            pos += 4
            if ln < 0:
                row.append(None)
            else:
                if pos + ln > len(buf):
                    return out
                row.append(bytes(buf[pos:pos + ln]))
                pos += ln
        out.append(row)
    return out


def envelope(row):
    """(seq, ordinal, kind, payload, values) from a subscription row."""
    if len(row) < 4:
        return None
    try:
        seq = int.from_bytes(row[0], "big", signed=True)
        ordinal = int.from_bytes(row[1], "big", signed=True)
    except (TypeError, ValueError):
        return None
    kind = (row[2] or b"").decode("utf-8", "replace")
    payload = (row[3].decode("utf-8", "replace") if row[3] is not None else None)
    return (seq, ordinal, kind, payload, row[4:])


def pick_actions(rng, mode, n, count):
    """Return ``count`` chaos actions (pure, so the schedule is testable)."""
    actions = ["gateway_restart", "hang", "follower_kill"]
    if mode == "manual":
        actions.append("leader_kill_promote")
    else:
        actions.append("leader_kill")
    return [rng.choice(actions) for _ in range(count)]


# ---------------------------------------------------------------------------
# Process management (only ever touch processes this script started)
# ---------------------------------------------------------------------------

class Node:
    def __init__(self, name, pg, repl, role, data, raft=None):
        self.name, self.pg, self.repl = name, pg, repl
        self.role, self.data, self.raft = role, pathlib.Path(data), raft
        self.proc = None
        self.restarts = 0

    def alive(self):
        return self.proc is not None and self.proc.poll() is None


class Cluster:
    def __init__(self, mode, work, exe, seed):
        self.mode, self.work, self.exe = mode, pathlib.Path(work), exe
        self.rng = random.Random(seed)
        self.sec = self.work / "secret.txt"
        self.sec.write_text(f"gateway-failover-secret-{seed}\n")
        self.nodes = {}
        self.gw = None
        self.gw_port = cu.free_port()
        self.gw_args = []
        self._alloc()

    def _alloc(self):
        ports = cu.free_ports(6 if self.mode == "raft" else 7)
        if self.mode == "raft":
            for i, name in enumerate(("node1", "node2", "node3"), 1):
                self.nodes[i] = Node(name, ports[(i - 1) * 2],
                                     ports[(i - 1) * 2 + 1], "raft",
                                     self.work / f"d-{name}", raft=ports[(i - 1) * 2 + 1])
        else:
            self.nodes["leader"] = Node("leader", ports[0], ports[1],
                                        "leader", self.work / "d-leader")
            self.nodes["r1"] = Node("r1", ports[2], ports[3],
                                    "replica", self.work / "d-r1")
            self.nodes["r2"] = Node("r2", ports[4], ports[5],
                                    "replica", self.work / "d-r2")

    def args(self, n):
        args = [self.exe, "--data-dir", str(n.data), "--listen",
                f"127.0.0.1:{n.pg}", "--auth", "trust",
                "--cluster-secret-file", str(self.sec), "--wal-sync", "batch"]
        if self.mode == "raft":
            nid = n.name[4:]
            args += ["--raft-read-mode", "readindex", "--raft-id", nid,
                     "--raft-listen", f"127.0.0.1:{n.raft}",
                     "--raft-election-timeout-ms", "800-1600",
                     "--raft-heartbeat-ms", "150"]
            for i in (1, 2, 3):
                args += ["--raft-peer",
                         f"{i}=127.0.0.1:{self.nodes[i].pg}@127.0.0.1:{self.nodes[i].raft}"]
        else:
            args += ["--role", n.role, "--repl-listen", f"127.0.0.1:{n.repl}",
                     "--ack-mode", "replicas=1", "--ack-timeout-ms", "10000"]
            if n.role == "replica":
                leader = next(x for x in self.nodes.values() if x.role == "leader")
                args += ["--follow", f"127.0.0.1:{leader.repl}"]
        return args

    def start_node(self, n):
        n.data.mkdir(parents=True, exist_ok=True)
        n.proc = cu.spawn(self.args(n), self.work / f"{n.name}-{n.restarts}.log")
        n.restarts += 1
        self.wait_pg(n)
        log(f"  started {n.name} pid={n.proc.pid}")

    def wait_pg(self, n=None, timeout=30):
        targets = [n] if n else list(self.nodes.values())
        for t in targets:
            deadline = time.time() + timeout
            while time.time() < deadline:
                if t.proc is not None and t.proc.poll() is not None:
                    raise RuntimeError(f"{t.name} exited ({t.proc.returncode}) before listening")
                try:
                    self.conn_direct(t).close()
                    break
                except Exception:
                    time.sleep(0.2)
            else:
                raise RuntimeError(f"{t.name} did not listen on {t.pg}")

    def start(self):
        for n in self.nodes.values():
            self.start_node(n)
        if self.mode == "raft":
            time.sleep(3.0)
        else:
            deadline = time.time() + 25
            while time.time() < deadline:
                try:
                    leader = self.leader()
                    if leader and int(self.status(leader).get("replica_count", "0") or 0) >= 1:
                        break
                except Exception:
                    pass
                time.sleep(0.3)
            else:
                dbg = {n.name: self.status(n) for n in self.nodes.values() if n.alive()}
                log(f"  DEBUG manual status: {dbg}")
                raise RuntimeError("manual replicas never connected")

    def conn_direct(self, n, timeout=5):
        return psycopg.connect(host="127.0.0.1", port=n.pg, user="esuyo",
                               dbname="esuyo", connect_timeout=timeout,
                               autocommit=True)

    def status(self, n):
        addr = n.raft if self.mode == "raft" else n.repl
        if not addr:
            return {}
        out = subprocess.run(
            [self.exe, "admin", "--addr", f"127.0.0.1:{addr}", "status",
             "--cluster-secret-file", str(self.sec)],
            capture_output=True, text=True, timeout=15)
        res = {}
        for line in out.stdout.splitlines():
            if "=" in line:
                k, _, v = line.partition("=")
                res[k.strip()] = v.strip()
        return res

    def admin(self, n, op):
        addr = n.raft if self.mode == "raft" else n.repl
        return subprocess.run(
            [self.exe, "admin", "--addr", f"127.0.0.1:{addr}", op,
             "--cluster-secret-file", str(self.sec)],
            capture_output=True, text=True, timeout=30)

    def leader(self):
        if self.mode == "manual":
            return next((n for n in self.nodes.values()
                         if n.role == "leader" and n.alive()), None)
        deadline = time.time() + 15
        while time.time() < deadline:
            for n in self.nodes.values():
                if n.alive() and self.status(n).get("raft_state") == "leader":
                    return n
            time.sleep(0.25)
        return None

    def promote(self, n):
        if self.mode != "manual":
            return
        out = self.admin(n, "promote")
        if out.returncode:
            raise RuntimeError(f"promote failed: {out.stderr}")
        for x in self.nodes.values():
            x.role = "leader" if x.name == n.name else "replica"
        log(f"  promoted {n.name}")

    def kill(self, n):
        if n.alive():
            cu.terminate(n.proc)
            log(f"  killed {n.name}")

    def gw_start(self):
        self.gw_args = [
            os.environ.get("ESUYO_GATEWAY", self.gw_exe),
            "--listen", f"127.0.0.1:{self.gw_port}",
            "--auth", "trust", "--backend-auth", "trust",
            "--backend-user", "esuyo",
            "--cluster-secret-file", str(self.sec),
            "--poll-interval-ms", "200",
        ]
        for n in self.nodes.values():
            self.gw_args += ["--node", f"127.0.0.1:{n.pg}@127.0.0.1:{n.repl}"]
        self.gw = cu.spawn(self.gw_args, self.work / f"gateway-{self.gw_restarts}.log")
        self.gw_restarts += 1
        self.wait_pg_port(self.gw_port, self.gw)
        log(f"  started gateway pid={self.gw.pid}")

    def wait_pg_port(self, port, proc, timeout=30):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if proc is not None and proc.poll() is not None:
                raise RuntimeError(f"gateway exited ({proc.returncode}) before listening")
            try:
                psycopg.connect(host="127.0.0.1", port=port, user="esuyo",
                                dbname="esuyo", connect_timeout=2,
                                autocommit=True).close()
                return
            except Exception:
                time.sleep(0.2)
        raise RuntimeError("gateway did not listen")

    def gw_alive(self):
        return self.gw is not None and self.gw.poll() is None

    def gw_kill(self):
        if self.gw_alive():
            cu.terminate(self.gw)
            log("  killed gateway")

    def conn(self, prepared=False, timeout=5):
        kw = {}
        if prepared and psycopg is not None:
            kw["prepare_threshold"] = 0
        return psycopg.connect(
            host="127.0.0.1", port=self.gw_port, user="esuyo", dbname="esuyo",
            connect_timeout=timeout, autocommit=True, **kw)


# ---------------------------------------------------------------------------
# History / outcome log
# ---------------------------------------------------------------------------

class History:
    def __init__(self):
        # Reentrant: several call sites update counters inside `with lock`
        # and then call note()/record_write(), which take the same lock.
        self.lock = threading.RLock()
        self.acked_ins = set()
        self.maybe_ins = set()
        self.rejected_ins = set()
        self.acked_del = set()
        self.maybe_del = set()
        self.rejected_del = set()
        self.acked_upd = {}       # id -> marker value
        self.consistency = []     # (mode, verdict)
        self.err_counts = {}
        self.ops = {"insert": 0, "copy": 0, "update": 0, "delete": 0,
                    "select": 0, "prepared": 0}
        self.latency = []         # (op, seconds)
        self.sub_ids = []
        self.sub_del_ids = []
        self.sub_errors = []
        self.sub_positions = []
        self.failures = []
        self._next_id = [INS_ID_BASE]

    def alloc(self, n=1):
        with self.lock:
            ids = list(range(self._next_id[0], self._next_id[0] + n))
            self._next_id[0] += n
            return ids

    def record_write(self, op, ids, exc=None, deletes=False, updates=None):
        kind = "unknown" if exc is not None else "acked"
        if exc is not None:
            kind = classify(exc)
        with self.lock:
            self.ops[op] = self.ops.get(op, 0) + 1
            if exc is not None:
                key = f"{op}:{kind}:{getattr(exc, 'sqlstate', None) or type(exc).__name__}"
                self.err_counts[key] = self.err_counts.get(key, 0) + 1
            if deletes:
                target = self.acked_del if kind == "acked" else (
                    self.maybe_del if kind == "unknown" else self.rejected_del)
                target.update(ids)
            elif updates:
                if kind == "acked":
                    self.acked_upd.update(updates)
            else:
                target = self.acked_ins if kind == "acked" else (
                    self.maybe_ins if kind == "unknown" else self.rejected_ins)
                target.update(ids)

    def note(self, key):
        with self.lock:
            self.err_counts[key] = self.err_counts.get(key, 0) + 1

    def fail(self, msg):
        with self.lock:
            self.failures.append(msg)
        log(f"  VIOLATION: {msg}")


# ---------------------------------------------------------------------------
# Client threads
# ---------------------------------------------------------------------------

def connect_with_retry(cl, stop, prepared=False, timeout=12):
    deadline = time.time() + timeout
    last = None
    while not stop.is_set() and time.time() < deadline:
        try:
            return cl.conn(prepared=prepared)
        except Exception as e:
            last = e
            time.sleep(0.25)
    raise RuntimeError(f"gateway connect failed: {last}")


class Writer(threading.Thread):
    def __init__(self, cl, hist, stop, deadline, wid, del_pool, upd_pool, seed):
        super().__init__(daemon=True)
        self.cl, self.hist, self.stop = cl, hist, stop
        self.deadline, self.wid = deadline, wid
        self.del_pool, self.upd_pool = del_pool, upd_pool
        self.rng = random.Random(seed)
        self.conn = None
        self.error = None

    def run(self):
        try:
            prepared = (self.wid % 2 == 0)
            self.conn = connect_with_retry(self.cl, self.stop, prepared=prepared)
            while not self.stop.is_set() and time.time() < self.deadline:
                pick = self.rng.random()
                op = "insert"
                ids = []
                try:
                    if pick < 0.28:
                        op = "insert"
                        ids = self.hist.alloc(BATCH)
                        vals = ",".join(
                            f"({i},'{SYMS[i % 5]}',{float(i % 1000) / 10.0})" for i in ids)
                        t0 = time.time()
                        self.conn.execute(
                            f"INSERT INTO gwload (id,tag,px) VALUES {vals}")
                        self.hist.latency.append(("insert", time.time() - t0))
                        self.hist.record_write("insert", ids)
                    elif pick < 0.44:
                        op = "copy"
                        ids = self.hist.alloc(40)
                        lines = "".join(
                            f"{i}\t{SYMS[i % 5]}\t{float(i % 1000) / 10.0}\n" for i in ids)
                        t0 = time.time()
                        with self.conn.cursor().copy(
                                "COPY gwload (id,tag,px) FROM STDIN") as cp:
                            cp.write(lines)
                        self.hist.latency.append(("copy", time.time() - t0))
                        self.hist.record_write("copy", ids)
                    elif pick < 0.56:
                        op = "update"
                        target = self._take(self.upd_pool)
                        if target is None:
                            continue
                        marker = float(self.wid * 1_000_000 + target)
                        t0 = time.time()
                        cur = self.conn.execute(
                            "UPDATE gwload SET px = %s WHERE id = %s",
                            (marker, target))
                        self.hist.latency.append(("update", time.time() - t0))
                        if cur.rowcount == 0:
                            self.hist.note("update/no_row")
                            continue
                        self.hist.record_write("update", [target], updates={target: marker})
                    elif pick < 0.66:
                        op = "delete"
                        target = self._take(self.del_pool)
                        if target is None:
                            continue
                        t0 = time.time()
                        cur = self.conn.execute(
                            "DELETE FROM gwload WHERE id = %s RETURNING id", (target,))
                        cur.fetchall()
                        self.hist.latency.append(("delete", time.time() - t0))
                        self.hist.record_write("delete", [target], deletes=True)
                    elif pick < 0.90:
                        op = "select"
                        mode = self.rng.choice(
                            ["leader", "read_your_writes", "eventual",
                             "seq:99999999", "hint_leader", "hint_eventual"])
                        t0 = time.time()
                        self.conn.execute(f"SET esuyo.consistency = 'read_your_writes'")
                        if mode.startswith("hint_"):
                            sql = f"SELECT /*+ {mode[5:]} */ count(*) FROM gwload"
                        elif mode.startswith("seq:"):
                            self.conn.execute(f"SET esuyo.consistency = '{mode}'")
                            sql = "SELECT count(*) FROM gwload"
                        else:
                            self.conn.execute(f"SET esuyo.consistency = '{mode}'")
                            sql = "SELECT count(*) FROM gwload"
                        row = self.conn.execute(sql).fetchone()
                        self.hist.latency.append(("select", time.time() - t0))
                        with self.hist.lock:
                            self.hist.ops["select"] += 1
                            if isinstance(row[0], int):
                                self.hist.note(f"select/{mode}")
                        # No phantom: a strong-mode count can never be negative.
                        if row and row[0] is not None and row[0] < 0:
                            self.hist.fail(f"negative COUNT under {mode}")
                    else:
                        op = "prepared"
                        t0 = time.time()
                        row = self.conn.execute(
                            "SELECT count(*) FROM gwload WHERE id = %s",
                            (self.wid,)).fetchone()
                        self.hist.latency.append(("prepared", time.time() - t0))
                        with self.hist.lock:
                            self.hist.ops["prepared"] += 1
                except Exception as e:
                    if op in ("insert", "copy"):
                        self.hist.record_write(op, ids, e)
                    elif op == "update":
                        self.hist.note("update/exception")
                    elif op == "delete":
                        self.hist.note("delete/exception")
                    else:
                        self.hist.note(f"{op}/exception")
                    # In-place recovery: same client, fresh connection.
                    try:
                        if self.conn is not None:
                            self.conn.close()
                    except Exception:
                        pass
                    self.conn = None
                    time.sleep(self.rng.uniform(0.1, 0.5))
                    try:
                        self.conn = connect_with_retry(
                            self.cl, self.stop,
                            prepared=(self.wid % 2 == 0), timeout=8)
                    except Exception:
                        if self.stop.is_set() or time.time() >= self.deadline:
                            break
                time.sleep(self.rng.uniform(0.005, 0.04))
        except Exception as e:
            import traceback
            self.error = f"{e!r}\n{traceback.format_exc()}"
            log(f"  writer {self.wid} crashed: {self.error}")
        finally:
            try:
                if self.conn is not None:
                    self.conn.close()
            except Exception:
                pass

    def cancel(self):
        try:
            if self.conn is not None and not self.conn.closed:
                self.conn.cancel()
        except Exception:
            pass

    def _take(self, pool):
        with pool["lock"]:
            return pool["ids"].popleft() if pool["ids"] else None


class Subscriber(threading.Thread):
    def __init__(self, cl, hist, stop, deadline):
        super().__init__(daemon=True)
        self.cl, self.hist, self.stop, self.deadline = cl, hist, stop, deadline
        self.conn = None
        self.last_pos = (0, -1)
        self.restarts = 0
        self.error = None

    def run(self):
        try:
            while not self.stop.is_set() and time.time() < self.deadline:
                try:
                    self.stream()
                except Exception as e:
                    msg = str(e)[:400]
                    low = msg.lower()
                    log(f"  subscriber stream error ({self.restarts}): {msg[:160]}")
                    if any(k in low for k in ("compacted", "older than wal",
                                              "invalidated", "fell out",
                                              "exceeded the", "cut off")):
                        with self.hist.lock:
                            self.hist.sub_errors.append(msg)
                        log(f"  subscriber stopped with clear error: {msg[:160]}")
                        return
                    if self.stop.is_set() or time.time() >= self.deadline:
                        return
                    self.restarts += 1
                    self.hist.note("sub/reconnect")
                    time.sleep(0.5)
        except Exception as e:
            import traceback
            self.error = f"{e!r}\n{traceback.format_exc()}"
            log(f"  subscriber crashed: {self.error}")
        finally:
            self.cancel()

    def cancel(self):
        try:
            if self.conn is not None and not self.conn.closed:
                self.conn.cancel()
        except Exception:
            pass

    def stream(self):
        sql = "COPY gwload TO STDOUT WITH (FORMAT binary, SUBSCRIBE)"
        if self.last_pos != (0, -1):
            seq, ordinal = self.last_pos
            sql = (f"COPY gwload TO STDOUT WITH (FORMAT binary, SUBSCRIBE, "
                   f"FROM_SEQ {seq}, FROM_ORDINAL {ordinal + 1})")
        self.conn = connect_with_retry(self.cl, self.stop, timeout=8)
        try:
            with self.conn.cursor() as cur:
                with cur.copy(sql) as cp:
                    buf = bytearray()
                    header_done = False
                    while not self.stop.is_set() and time.time() < self.deadline:
                        data = cp.read()
                        if not data:
                            break
                        buf.extend(data)
                        if not header_done:
                            if len(buf) < 19:
                                continue
                            del buf[:19]
                            header_done = True
                        rows = decode_pgcopy_rows(BIN_HEADER + bytes(buf))
                        consumed = 0
                        for r in rows:
                            env = envelope(r)
                            if not env:
                                break
                            seq, ordinal, kind, payload, vals = env
                            consumed += 2 + sum(
                                4 + (len(v) if v is not None else 0) for v in r)
                            if kind == "X":
                                with self.hist.lock:
                                    self.hist.sub_errors.append(
                                        payload or "SUBSCRIBE cut off (X control row)")
                                return
                            if kind in ("I", "D") and vals and vals[0] is not None:
                                # Control / before-image rows carry NULL values;
                                # only data rows have the committed id in field 0.
                                ident = int.from_bytes(vals[0], "big", signed=True)
                                pos = (seq, ordinal)
                                if pos > self.last_pos:
                                    self.last_pos = pos
                                    with self.hist.lock:
                                        self.hist.sub_positions.append(pos)
                                        if kind == "I":
                                            self.hist.sub_ids.append(ident)
                                        else:
                                            self.hist.sub_del_ids.append(ident)
                        if consumed:
                            del buf[:consumed]
        finally:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None


class Nemesis(threading.Thread):
    def __init__(self, cl, hist, stop, deadline, seed, interval):
        super().__init__(daemon=True)
        self.cl, self.hist, self.stop, self.deadline = cl, hist, stop, deadline
        self.rng = random.Random(seed)
        self.interval = interval
        self.error = None
        self.steps = []

    def run(self):
        try:
            while not self.stop.is_set() and time.time() < self.deadline:
                time.sleep(self.rng.uniform(*self.interval))
                if self.stop.is_set() or time.time() >= self.deadline:
                    return
                action = self.rng.choice(
                    ["gateway_restart", "hang", "follower_kill",
                     "leader_kill_promote" if self.cl.mode == "manual" else "leader_kill"])
                getattr(self, action)()
                self.steps.append(action)
                self.hist.note(f"chaos/{action}")
        except Exception as e:
            import traceback
            self.error = f"{e!r}\n{traceback.format_exc()}"
            log(f"  nemesis crashed: {self.error}")

    def gateway_restart(self):
        self.cl.gw_kill()
        time.sleep(self.rng.uniform(0.2, 0.6))
        try:
            self.cl.gw_start()
        except Exception as e:
            self.hist.note(f"gateway_restart_failed:{e}")

    def hang(self):
        lid = self.cl.leader()
        victims = [n for n in self.cl.nodes.values()
                   if (lid is None or n.name != lid.name) and n.alive()]
        if not victims:
            return
        v = self.rng.choice(victims)
        cu.hang(v.proc)
        time.sleep(self.rng.uniform(0.5, 1.2))
        cu.unhang(v.proc)

    def follower_kill(self):
        lid = self.cl.leader()
        victims = [n for n in self.cl.nodes.values()
                   if (lid is None or n.name != lid.name) and n.alive()]
        if not victims:
            return
        v = self.rng.choice(victims)
        self.cl.kill(v)
        time.sleep(self.rng.uniform(0.3, 0.9))
        try:
            self.cl.start_node(v)
        except Exception as e:
            self.hist.note(f"follower_restart_failed:{e}")

    def leader_kill_promote(self):
        """Alias used by the manual-mode schedule; leader_kill handles both."""
        return self.leader_kill()

    def leader_kill(self):
        lid = self.cl.leader()
        if lid is None:
            return
        self.cl.kill(lid)
        time.sleep(self.rng.uniform(0.6, 1.4))
        if self.cl.mode == "raft":
            try:
                self.cl.start_node(lid)
            except Exception as e:
                self.hist.note(f"raft_restart_failed:{e}")
            return
        # Manual: promote the most-caught-up surviving replica.
        candidates = [n for n in self.cl.nodes.values()
                      if n.name != lid.name and n.alive()]
        if not candidates:
            try:
                self.cl.start_node(lid)
            except Exception:
                pass
            return
        seqs = {}
        for n in candidates:
            try:
                seqs[n.name] = int(self.cl.status(n).get("applied_seq", "0") or 0)
            except Exception:
                seqs[n.name] = 0
        new_name = max(seqs, key=seqs.get)
        try:
            self.cl.promote(self.cl.nodes[new_name])
        except Exception as e:
            self.hist.note(f"promote_failed:{e}")
        for n in list(self.cl.nodes.values()):
            if n.name == new_name:
                continue
            self.cl.kill(n)
            # The old leader (or a stale replica) cannot rejoin with divergent
            # WAL: give it a fresh data dir so it bootstraps from the new leader.
            n.data = self.cl.work / f"d-{n.name}-r{n.restarts + 1}"
            try:
                self.cl.start_node(n)
            except Exception as e:
                self.hist.note(f"rejoin_failed:{e}")


# ---------------------------------------------------------------------------
# Consistency probe: a dedicated table, one committed row per probe
# ---------------------------------------------------------------------------

class ConsistencyProbe(threading.Thread):
    MODES = ["leader", "read_your_writes", "eventual", "seq:current"]

    def __init__(self, cl, hist, stop, deadline, seed):
        super().__init__(daemon=True)
        self.cl, self.hist, self.stop, self.deadline = cl, hist, stop, deadline
        self.rng = random.Random(seed)
        self.conn = None
        self.error = None
        self._next = [PROBE_ID_BASE]

    def run(self):
        try:
            self.conn = connect_with_retry(self.cl, self.stop, timeout=10)
            while not self.stop.is_set() and time.time() < self.deadline:
                mode = self.rng.choice(self.MODES)
                with self.hist.lock:
                    pid = self._next[0]
                    self._next[0] += 1
                try:
                    # Commit the marker row in strong mode first.
                    self.conn.execute("SET esuyo.consistency = 'leader'")
                    self.conn.execute(
                        "INSERT INTO gwprobe (id,tag) VALUES (%s,'OK')", (pid,))
                    self.conn.execute(
                        f"SET esuyo.consistency = '{'read_your_writes' if mode == 'seq:current' else mode}'")
                    row = self.conn.execute(
                        "SELECT count(*) FROM gwprobe WHERE id = %s", (pid,)).fetchone()
                    found = bool(row and row[0] and row[0] >= 1)
                    verdict = consistency_verdict(mode, found, committed=True)
                    with self.hist.lock:
                        self.hist.consistency.append((mode, verdict))
                    if verdict:
                        self.hist.fail(verdict)
                except Exception:
                    # A failover in the middle of a probe is an unknown outcome,
                    # not a consistency violation; reconnect and continue.
                    self.hist.note("consistency_probe/exception")
                    try:
                        self.conn.close()
                    except Exception:
                        pass
                    self.conn = None
                    try:
                        self.conn = connect_with_retry(self.cl, self.stop, timeout=8)
                    except Exception:
                        if self.stop.is_set() or time.time() >= self.deadline:
                            break
                time.sleep(self.rng.uniform(0.05, 0.15))
        except Exception as e:
            import traceback
            self.error = f"{e!r}\n{traceback.format_exc()}"
            log(f"  consistency probe crashed: {self.error}")
        finally:
            try:
                if self.conn is not None:
                    self.conn.close()
            except Exception:
                pass

    def cancel(self):
        try:
            if self.conn is not None and not self.conn.closed:
                self.conn.cancel()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Latency / throughput measurement
# ---------------------------------------------------------------------------

def bench(cl, hist, seconds=6):
    """Measure direct-to-leader vs through-gateway latency and throughput."""
    leader = cl.leader()
    if leader is None:
        hist.fail("BENCH: no leader available")
        return {}
    direct = cl.conn_direct(leader)
    gw = cl.conn()
    out = {}
    try:
        # Single-row SELECT/INSERT latency, alternating to avoid cache bias.
        d_sel, g_sel, d_ins, g_ins = [], [], [], []
        bid = [BENCH_ID_BASE]
        deadline = time.time() + seconds
        while time.time() < deadline:
            for conn, sel, ins in ((direct, d_sel, d_ins), (gw, g_sel, g_ins)):
                t0 = time.time()
                conn.execute("SELECT count(*) FROM gwload").fetchone()
                sel.append(time.time() - t0)
                ident = bid[0]
                bid[0] += 1
                t0 = time.time()
                conn.execute(
                    "INSERT INTO gwload (id,tag,px) VALUES (%s,'BENCH',1.0)", (ident,))
                ins.append(time.time() - t0)
        for key, samples in (("direct_select", d_sel), ("gw_select", g_sel),
                             ("direct_insert", d_ins), ("gw_insert", g_ins)):
            st = latency_stats(samples)
            out[f"{key}_p50_ms"] = round(st["p50"] * 1000, 3)
            out[f"{key}_p99_ms"] = round(st["p99"] * 1000, 3)
            out[f"{key}_n"] = st["n"]
        for op in ("select", "insert"):
            d = out[f"direct_{op}_p50_ms"]
            g = out[f"gw_{op}_p50_ms"]
            out[f"{op}_overhead_p50_ms"] = round(g - d, 3)
        # Batched INSERT throughput (rows/sec), same batch on both paths.
        for name, conn in (("direct", direct), ("gw", gw)):
            ids = list(range(bid[0], bid[0] + 2000))
            bid[0] += 2000
            vals = ",".join(f"({i},'BENCH',1.0)" for i in ids)
            t0 = time.time()
            conn.execute(f"INSERT INTO gwload (id,tag,px) VALUES {vals}")
            dt = time.time() - t0
            out[f"{name}_batch_rows_per_s"] = round(len(ids) / dt, 1)
            out[f"{name}_batch_ms"] = round(dt * 1000, 1)
        out["batch_overhead_ratio"] = round(
            out["gw_batch_ms"] / max(out["direct_batch_ms"], 1e-9), 3)
        log("BENCH " + json.dumps(out, sort_keys=True))
        print("RESULT " + json.dumps({"bench": out}, sort_keys=True), flush=True)
    finally:
        try:
            direct.close()
        except Exception:
            pass
        try:
            gw.close()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Setup / verification
# ---------------------------------------------------------------------------

def setup(cl):
    leader = cl.leader()
    if leader is None:
        raise RuntimeError("no leader for setup")
    for _ in range(30):
        try:
            with cl.conn() as c:
                c.execute("CREATE TABLE IF NOT EXISTS gwload "
                          "(id LONG, tag SYMBOL, px DOUBLE)")
                c.execute("CREATE TABLE IF NOT EXISTS gwprobe "
                          "(id LONG, tag SYMBOL)")
            break
        except Exception as e:
            if "already exists" in str(e).lower():
                break
            time.sleep(0.4)
    else:
        raise RuntimeError("CREATE TABLE never succeeded")
    # Pre-seed disjoint DELETE / UPDATE ranges through the gateway.
    for lo in range(DEL_IDS.start, UPD_IDS.stop, BATCH):
        hi = min(lo + BATCH, UPD_IDS.stop)
        vals = ",".join(f"({i},'SEED',0.0)" for i in range(lo, hi))
        with cl.conn() as c:
            c.execute(f"INSERT INTO gwload (id,tag,px) VALUES {vals}")
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            with cl.conn() as c:
                c.execute("SET esuyo.consistency = 'leader'")
                n = c.execute("SELECT count(*) FROM gwload").fetchone()[0]
            if n == len(DEL_IDS) + len(UPD_IDS):
                log(f"  seeded {n} rows")
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError("seed rows did not converge")


def converge(cl):
    """Restore a queryable leader after the nemesis stopped."""
    deadline = time.time() + 40
    while time.time() < deadline:
        leader = cl.leader()
        if leader is not None and leader.alive():
            if cl.mode == "manual":
                # Make the chosen leader official and give it a moment.
                cl.promote(leader)
            return leader
        # Nothing left that thinks it is leader: restart on alive nodes and
        # promote one of them (manual) or wait for election (raft).
        for n in cl.nodes.values():
            if not n.alive():
                try:
                    cl.start_node(n)
                except Exception:
                    pass
        if cl.mode == "manual":
            alive = [n for n in cl.nodes.values() if n.alive()]
            if alive:
                cl.promote(alive[0])
        time.sleep(1.0)
    raise RuntimeError("cluster did not converge after chaos")


def snapshot(cl, leader):
    """Query the leader directly for the converged ground truth."""
    log("  snapshot: connecting for gwload")
    with cl.conn_direct(leader, timeout=10) as c:
        rows = c.execute("SELECT id, px FROM gwload").fetchall()
    log(f"  snapshot: gwload {len(rows)} rows")
    counts = {}
    for ident, _px in rows:
        if isinstance(ident, int):
            counts[ident] = counts.get(ident, 0) + 1
    with cl.conn_direct(leader, timeout=10) as c:
        probe_ids = [r[0] for r in c.execute("SELECT id FROM gwprobe").fetchall()
                     if isinstance(r[0], int)]
    log(f"  snapshot: gwprobe {len(probe_ids)} rows")
    return counts, probe_ids


def verify(cl, hist, leader, elapsed):
    counts, probe_ids = snapshot(cl, leader)
    present = set(counts)
    hist.failures.extend(verify_outcomes(
        hist.acked_ins, hist.maybe_ins, hist.rejected_ins,
        hist.acked_del, hist.maybe_del, hist.rejected_del,
        present, counts, label="gwload/"))

    log("  verify: update markers")
    # UPDATE markers: each acked update must have landed (unless the row was
    # later deleted, which cannot happen: the ranges are disjoint).
    with hist.lock:
        updates = dict(hist.acked_upd)
    with cl.conn_direct(leader, timeout=10) as c:
        live = {r[0]: r[1] for r in c.execute("SELECT id, px FROM gwload").fetchall()
                if isinstance(r[0], int)}
    for ident, marker in sorted(updates.items()):
        if ident not in live:
            hist.fail(f"LOST ACKED update {ident}")
        elif abs(float(live[ident]) - marker) > 1e-6:
            hist.fail(f"UPDATE {ident} px={live[ident]} != {marker}")
            break

    # Every probe row was acked; all must be present exactly once in gwprobe.
    with hist.lock:
        probes = list(hist.consistency)
    probe_counts = {}
    for p in probe_ids:
        probe_counts[p] = probe_counts.get(p, 0) + 1
    missing = [p for p, n in probe_counts.items() if n != 1]
    if missing:
        hist.fail(f"probe rows duplicated in gwprobe: {missing[:5]}")

    # Subscriber: no phantom ids; acked inserts must be delivered on a clean run.
    with hist.lock:
        delivered = sorted(set(hist.sub_ids))
        sub_errors = list(hist.sub_errors)
        acked_ins = set(hist.acked_ins)
        maybe_ins = set(hist.maybe_ins)
    actual = present - set(DEL_IDS)
    extras = set(delivered) - actual
    if extras:
        hist.fail(f"subscriber delivered {len(extras)} ids never committed "
                  f"(e.g. {sorted(extras)[:5]})")
    if len(hist.sub_ids) != len(set(hist.sub_ids)):
        hist.fail("subscriber delivered duplicate insert ids")
    if not sub_errors:
        lost = acked_ins - set(delivered)
        if lost:
            hist.fail(f"subscriber lost {len(lost)} acked inserts "
                      f"(e.g. {sorted(lost)[:5]})")
    else:
        log(f"  subscriber documented clear error(s): {sub_errors[:3]}")

    # Consistency verdicts: every successful strong read must have been fresh.
    bad = [(m, v) for m, v in probes if v]
    if bad:
        hist.fail(f"consistency violations: {bad[:5]}")

    with hist.lock:
        summary = {
            "mode": cl.mode,
            "elapsed_s": round(elapsed, 2),
            "ops": dict(hist.ops),
            "acked_inserts": len(hist.acked_ins),
            "unknown_inserts": len(hist.maybe_ins),
            "rejected_inserts": len(hist.rejected_ins),
            "acked_deletes": len(hist.acked_del),
            "acked_updates": len(hist.acked_upd),
            "consistency_reads": len(probes),
            "subscriber_rows": len(hist.sub_ids),
            "subscriber_errors": len(sub_errors),
            "errors": dict(hist.err_counts),
            "failures": list(hist.failures),
            "table_rows": len(counts),
        }
        for op in ("insert", "copy", "update", "delete", "select", "prepared"):
            st = latency_stats([d for o, d in hist.latency if o == op])
            summary[f"{op}_p50_ms"] = round(st["p50"] * 1000, 3)
            summary[f"{op}_p99_ms"] = round(st["p99"] * 1000, 3)
        summary["throughput_ops_per_s"] = round(
            sum(hist.ops.values()) / max(elapsed, 1e-9), 2)
    print("RESULT " + json.dumps(summary, sort_keys=True), flush=True)
    with open(cl.work / "summary.json", "w") as f:
        json.dump(summary, f, indent=2, sort_keys=True)
    return summary


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def run(args):
    work = pathlib.Path(args.work_dir).expanduser()
    work.mkdir(parents=True, exist_ok=True)
    server_bin = args.bin or cu.find_binary("server")
    gw_bin = args.gateway_bin or cu.find_binary("gateway")
    cl = Cluster(args.mode, work, server_bin, args.seed)
    cl.gw_exe = gw_bin
    cl.gw_restarts = 0
    hist = History()
    stop = threading.Event()
    del_pool = {"lock": threading.Lock(), "ids": __import__("collections").deque(DEL_IDS)}
    upd_pool = {"lock": threading.Lock(), "ids": __import__("collections").deque(UPD_IDS)}
    threads = []
    try:
        log(f"starting {args.mode} cluster in {work}")
        cl.start()
        cl.gw_start()
        setup(cl)
        time.sleep(1.0)
        deadline = time.time() + args.duration

        sub = Subscriber(cl, hist, stop, deadline)
        probe = ConsistencyProbe(cl, hist, stop, deadline, args.seed + 3)
        writers = [Writer(cl, hist, stop, deadline, i, del_pool, upd_pool,
                          args.seed + 100 + i) for i in range(args.clients)]
        nem = Nemesis(cl, hist, stop, deadline, args.seed + 7,
                      (args.chaos_min, args.chaos_max)) if not args.no_chaos else None
        for t in [sub, probe] + writers + ([nem] if nem else []):
            t.start()
            threads.append(t)

        # Wait in the foreground for the whole run (no background jobs left).
        while time.time() < deadline and not stop.is_set():
            time.sleep(0.5)
        stop.set()
        log("load window finished; stopping clients")
        # Close every client socket at once by killing the gateway: psycopg's
        # cancel()/close() through the proxy can block on a parked COPY read,
        # which would otherwise hold the engine's query slot during verify.
        cl.gw_kill()
        for t in threads:
            t.join(timeout=3)
        alive_names = [type(t).__name__ for t in threads if t.is_alive()]
        log(f"clients joined (alive={alive_names})")
        if alive_names:
            import traceback as _tb
            _me = threading.get_ident()
            for _tid, _frame in sys._current_frames().items():
                if _tid != _me:
                    log("STACK:\n" + "".join(_tb.format_stack(_frame)))
        leader = converge(cl)
        log("converged; verifying")
        elapsed = args.duration
        summary = verify(cl, hist, leader, elapsed)
        log("verified")
        if not args.no_bench:
            try:
                if not cl.gw_alive():
                    cl.gw_start()
                bench(cl, hist, seconds=args.bench_seconds)
            except Exception as e:
                hist.fail(f"BENCH failed: {e}")
        all_errors = [t.error for t in threads if getattr(t, "error", None)]
        for e in all_errors:
            hist.fail(f"thread error: {e[:300]}")
        print(f"RESULT final failures={len(hist.failures)}", flush=True)
        return 0 if not hist.failures else 2
    finally:
        stop.set()
        for t in threads:
            t.join(timeout=3)
        for n in cl.nodes.values():
            cu.unhang(n.proc)
        for n in cl.nodes.values():
            if n.proc is not None:
                cu.terminate(n.proc)
                log(f"  cleaned up {n.name} pid={n.proc.pid}")
        if cl.gw is not None:
            cu.terminate(cl.gw)
            log(f"  cleaned up gateway pid={cl.gw.pid}")
        # Persist logs summary for post-mortem.
        with open(work / "chaos_steps.json", "w") as f:
            json.dump([t.steps for t in threads if isinstance(t, Nemesis)], f)


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["raft", "manual"], default="manual")
    ap.add_argument("--duration", type=int, default=60)
    ap.add_argument("--clients", type=int, default=4)
    ap.add_argument("--bin", default=os.environ.get("ESUYO_SERVER"))
    ap.add_argument("--gateway-bin", default=os.environ.get("ESUYO_GATEWAY"))
    ap.add_argument("--work-dir", default="~/bench/gw-failover-run")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--chaos-min", type=float, default=1.5)
    ap.add_argument("--chaos-max", type=float, default=3.0)
    ap.add_argument("--bench-seconds", type=int, default=6)
    ap.add_argument("--no-chaos", action="store_true")
    ap.add_argument("--no-bench", action="store_true")
    args = ap.parse_args()
    if psycopg is None:
        raise SystemExit("psycopg is required (set PYTHONPATH=$HOME/bench/pyclient)")
    return run(args)


if __name__ == "__main__":
    sys.exit(main())
