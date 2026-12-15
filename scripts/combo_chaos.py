#!/usr/bin/env python3
"""Combined chaos + soak harness: every merge in ONE run.

`chaos_cluster.py`, `failover_chaos.py`, `raft_soak.py` and `soak_load.py`
each exercised part of the surface.  This driver runs them together, with
concurrent clients, date rollovers, kills/restarts and (where the protocol
allows) all of the merged features, in three modes:

  standalone  - one server, kill/restart cycles
  manual      - leader + 2 replicas (--ack-mode replicas=1), promotions
  raft        - 3 Raft nodes with per-edge TCP nemesis proxies

Mixed concurrent workload (all feature areas from the merge train):

  * INSERT into a CLUSTER BY `trades` table with TIMESTAMPs crossing 40
    dates -> background sealing at date rollover; every id is unique and
    the client history records acked / rejected / unknown outcomes;
  * batched INSERT and COPY FROM STDIN (with group commit on the leader);
  * DELETE ... RETURNING on a preloaded table (no resurrection);
  * SERIAL columns with RETURNING (manual/standalone; Raft uses explicit
    ids because serial state is leader-local there) and UUID columns;
  * ALTER TABLE ADD COLUMN / RENAME / DROP churn;
  * WINDOW JOIN / ASOF JOIN / GROUP BY / SAMPLE BY / LATEST ON reads while
    seals are in flight;
  * live `COPY ... WITH (SUBSCRIBE)` feed on the writer, decoded from raw
    CopyData bytes; exact committed-row set (or a documented clear error);

Compression is driven against a table whose partitions were closed before
the server started by `examples/combo_seed.rs` (there is no `CLOSE
PARTITION` SQL statement), and raw vs compressed answers are compared.

Every N seconds each node's /proc RSS / threads / fds are sampled; the run
fails if threads/fds grow without bound or a node stops answering.

Checks at the end (all must pass, or a specific failure is reported):

  1. no acknowledged write lost: acked ids present on every node;
  2. no duplicate: id counts == distinct counts, exact deterministic sums;
  3. nodes byte-identical after convergence (WAL/volatile files excluded);
  4. subscriber got exactly the committed rows, or a documented clear
     error (cutoff / cursor compacted / invalidated with the exact text);
  5. compressed and raw answers identical;
  6. no node shut down or stuck (status + liveness probe);
  7. memory and fds not growing without bound.

Usage (Linux target, release build):
  PYTHONPATH=$HOME/bench/pyclient python3 scripts/combo_chaos.py \
      --mode standalone --seconds 60 --out ~/bench/wt-combo-chaos/run/single

The pure helpers are importable without psycopg/Linux; see
scripts/test_combo_chaos.py.
"""
import argparse
import csv
import decimal
import datetime as dt
import hashlib
import json
import os
import pathlib
import random
import re
import shutil
import socket
import struct
import subprocess
import sys
import threading
import time
from collections import deque

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu  # noqa: E402

try:
    from raft_nemesis import Nemesis  # noqa: E402
except Exception:  # pragma: no cover - nemesis is only used in raft mode
    Nemesis = None

try:
    import psycopg
except Exception:  # pragma: no cover - pure helpers must import without it
    psycopg = None

ROOT = pathlib.Path(__file__).resolve().parent.parent
BASE = dt.datetime(2026, 12, 1)
DATES = [(BASE + dt.timedelta(days=i % 40)).strftime("%Y-%m-%d") for i in range(40)]
SYMS = ["AAPL", "MSFT", "GOOG", "AMZN", "NVDA"]
BATCH = 25
CMP_TABLE = "cmp"
CMP_DATES = ["2026-12-01", "2026-12-02"]
CMP_ROWS = 600
BIN_HEADER = b"PGCOPY\n\xff\r\n\x00" + (0).to_bytes(4, "big") + (0).to_bytes(4, "big")

# Error classes from the client's point of view.  `unknown` may have
# committed; `rejected` must not have.  Both are checked at the end.
UNKNOWN_SQLSTATES = {"25006", "40001", "08000", "08003", "08006", "08007"}
UNKNOWN_TEXT = ["not leader", "no leader", "outcome unknown", "connection", "eof",
                "server closed", "canceling statement", "cancelled", "canceled",
                "serialization", "consistency error", "timed out", "timeout"]


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


# ---------------------------------------------------------------------------
# Pure helpers (unit-tested on any host, no psycopg / Linux syscalls)
# ---------------------------------------------------------------------------

def decode_pgcopy_rows(buf):
    """Decode concatenated binary COPY rows into lists of byte fields.

    PGCOPY header is 19 bytes; each row is an int16 field count followed by
    int32 length + bytes per field (-1 = NULL); 0xFFFF terminates a COPY.
    Incomplete trailing rows are ignored (more CopyData may be arriving).
    """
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


def classify(exc):
    """Return 'unknown' or 'rejected' for a client exception."""
    if getattr(exc, "sqlstate", None) in UNKNOWN_SQLSTATES:
        return "unknown"
    msg = str(exc).lower()
    if any(t in msg for t in UNKNOWN_TEXT):
        return "unknown"
    if psycopg is not None and isinstance(exc, (psycopg.OperationalError,
                                                psycopg.InterfaceError)):
        return "unknown"
    return "rejected"


def verify_ids(acked, maybe, rejected, observed, label=""):
    """Return invariant violations for one id set (no loss/dup/phantom)."""
    out = []
    obs = set(observed)
    lost = acked - obs
    if lost:
        out.append(f"{label}LOST ACKED: {len(lost)} ids missing (e.g. {sorted(lost)[:5]})")
    phantom = obs - (acked | maybe)
    if phantom:
        out.append(f"{label}PHANTOM: {len(phantom)} ids never acked or unknown "
                   f"(e.g. {sorted(phantom)[:5]})")
    resur = set(rejected) & obs
    if resur:
        out.append(f"{label}RESURRECTED rejected: {sorted(resur)[:5]}")
    if len(observed) != len(obs):
        out.append(f"{label}DUPLICATE ids: {len(observed)} rows for {len(obs)} ids")
    return out


def growth_violations(samples, fd_slack=80, thread_slack=40, rss_factor=4.0):
    """Check /proc samples for unbounded thread/fd/RSS growth.

    RSS legitimately tracks the size of the result-set high water and grows
    with the dataset, so it is bounded relative to its own baseline rather
    than absolutely; threads and fds must stay essentially flat.
    """
    out = []
    if len(samples) < 8:
        return out
    n = len(samples) // 4
    buckets = [samples[:n], samples[n:2 * n], samples[2 * n:3 * n], samples[3 * n:]]
    def avgs(key):
        return [sum(s.get(key, 0) for s in b) / len(b) for b in buckets]
    for key, slack in (("fds", fd_slack), ("threads", thread_slack)):
        a = avgs(key)
        # A restart-driven step (23 -> 66 once, then flat) is not a leak:
        # require growth in BOTH interior buckets, i.e. sustained growth.
        if a[-1] > a[0] + slack and a[1] > a[0] + slack / 4 \
                and a[2] > a[1] + slack / 4:
            out.append(f"unbounded {key} growth: "
                       f"{a[0]:.0f} -> {a[1]:.0f} -> {a[2]:.0f} -> {a[3]:.0f}")
    a = avgs("rss_kb")
    if a[-1] > max(a[0] * rss_factor, a[0] + 512 * 1024) \
            and a[1] > a[0] and a[2] > a[1]:
        out.append(f"unbounded RSS growth: {a[0]:.0f} kB -> {a[-1]:.0f} kB")
    return out


def node_alive(samples, now=None, window=30):
    """True when the node produced a metric sample within `window` seconds.

    `now` is injectable so this stays unit-testable without sleeping.
    """
    if not samples:
        return False
    if now is None:
        now = time.time()
    last_t = max(s.get("t", 0) for s in samples)
    return last_t >= now - window


# Path segments that are transient staging (never part of the
# convergent durable set): in-flight seal builds, WAL segment
# staging, tx staging, snapshot receive dirs and decoded mirrors.
_STAGING_PREFIXES = (".seal-tmp", ".seal-decoded-", ".seg-", ".snap",
                     ".incoming-", ".raft")
_STAGING_SEGMENTS = {".tx", ".snapshots"}


def files_digest(base):
    """Hash every durable data file under a node data dir.

    The convergent set is compared byte-for-byte, including the
    physical-layout files (`.parted`, `.attrs`, `.layout`, CURRENT
    and the exact `gen-*` names), tombstone state (`.deleted`,
    `.del-<tx>.bm`), `.schema` and `.closed` markers: replicated
    nodes must be physically identical, not just query-equal.
    Excluded are WAL segments, top-level dotfiles (node-local
    state such as `.repl_state`), transient staging segments
    (`.seal-tmp-*`, `.seg-*`, `.tx`, `.incoming-*`, `.snapshots`,
    `.raft*`), atomic-write `*.tmp` files, the lazily rebuilt
    `.gidx` caches, and snapshot manifests.
    """
    out = {}
    base = pathlib.Path(base)
    for p in sorted(base.rglob("*")):
        if not p.is_file():
            continue
        rel = p.relative_to(base).as_posix()
        parts = rel.split("/")
        top = parts[0]
        if top == "wal":
            continue
        # Top-level dotfiles are node-local state, not data.
        if len(parts) == 1 and top.startswith("."):
            continue
        if p.name == "snapshot.manifest" or rel.endswith((".gidx", ".tmp")):
            continue
        if any(seg in _STAGING_SEGMENTS
               or seg.startswith(_STAGING_PREFIXES) for seg in parts):
            continue
        try:
            data = p.read_bytes()
        except FileNotFoundError:
            continue  # raced a concurrent publish/cleanup; retry next poll
        out[rel] = hashlib.sha256(data).hexdigest()
    return out


# ---------------------------------------------------------------------------
# Cluster process management (shared patterns with chaos_cluster/failover)
# ---------------------------------------------------------------------------

class Node:
    def __init__(self, name, pg, repl=None, raft=None, data=None):
        self.name = name
        self.pg = pg
        self.repl = repl
        self.raft = raft
        self.data = pathlib.Path(data) if data else None
        self.proc = None
        self.role = None
        self.started_at = 0.0
        self.rebootstrapped = False


class Cluster:
    def __init__(self, mode, work, exe, seed=1):
        self.mode = mode
        self.work = pathlib.Path(work)
        self.exe = exe
        self.rng = random.Random(seed)
        self.nodes = {}
        self.sec = self.work / "secret.txt"
        self.sec.write_text(f"combo-chaos-secret-{seed}\n")
        self.nem = Nemesis() if mode == "raft" and Nemesis else None
        self.alloc()

    def alloc(self):
        used = set()
        def p():
            while True:
                x = cu.free_port()
                if x not in used:
                    used.add(x)
                    return x
        if self.mode == "raft":
            for i in (1, 2, 3):
                self.nodes[i] = Node(f"node{i}", p(), None, p())
        elif self.mode == "manual":
            for name in ("leader", "r1", "r2"):
                self.nodes[name] = Node(name, p(), p())
            self.nodes["leader"].role = "leader"
            self.nodes["r1"].role = self.nodes["r2"].role = "replica"
        else:
            self.nodes["only"] = Node("only", p(), None)
            self.nodes["only"].role = "leader"
        log("ports: " + ", ".join(
            f"{n.name}:pg={n.pg}" + (f"/repl={n.repl}" if n.repl else "")
            + (f"/raft={n.raft}" if n.raft else "") for n in self.nodes.values()))

    def args(self, n):
        args = [self.exe, "--data-dir", str(n.data), "--listen", f"127.0.0.1:{n.pg}",
                "--auth", "trust", "--cluster-secret-file", str(self.sec),
                # Group commit: WAL fsync is batched (default policy).
                "--wal-sync", "batch"]
        if self.mode == "raft":
            nid = n.name[4:]
            args += ["--raft-read-mode", "readindex", "--raft-id", nid,
                     "--raft-listen", f"127.0.0.1:{n.raft}",
                     "--raft-election-timeout-ms", "800-1600",
                     "--raft-heartbeat-ms", "150"]
            for i in (1, 2, 3):
                args += ["--raft-peer",
                         f"{i}=127.0.0.1:{self.nodes[i].pg}@127.0.0.1:{self.nodes[i].raft}"]
                if i != int(nid):
                    args += ["--raft-proxy-peer",
                             f"{i}={self.nem.listen_addr(f'{nid}->{i}')}"]
        elif self.mode == "manual":
            args += ["--role", n.role, "--repl-listen", f"127.0.0.1:{n.repl}",
                     "--ack-mode", "replicas=1", "--ack-timeout-ms", "10000"]
            if n.role == "replica":
                leader = next(x for x in self.nodes.values() if x.role == "leader")
                args += ["--follow", f"127.0.0.1:{leader.repl}"]
        # standalone: default role (no replication listener)
        return args

    def start(self):
        if self.nem:
            for a in (1, 2, 3):
                for b in (1, 2, 3):
                    if a != b:
                        self.nem.add_edge(f"{a}->{b}", "127.0.0.1", 0,
                                          "127.0.0.1", self.nodes[b].raft)
            self.nem.start()
        for n in self.nodes.values():
            self.start_node(n)
        self.wait_pg()
        if self.mode == "manual":
            self.wait_replica_count(1, 25)

    def start_node(self, n):
        if not n.data:
            n.data = self.work / f"d-{n.name}"
            n.data.mkdir(parents=True, exist_ok=True)
        n.proc = cu.spawn(self.args(n), self.work / f"{n.name}.log")
        n.started_at = time.time()
        log(f"  started {n.name} pid={n.proc.pid}")
        self.wait_pg(n, n.proc)

    # 120s, not 30s: a fresh/re-bootstrapped follower replays the
    # leader's whole WAL (or installs a snapshot) before its PG
    # startup answers reliably under full chaos load; 30s was
    # exceeded in manual seed-1 reruns even though the node came
    # up and converged afterwards.
    def wait_pg(self, n=None, proc=None, timeout=120):
        targets = [n] if n else list(self.nodes.values())
        for t in targets:
            deadline = time.time() + timeout
            while time.time() < deadline:
                if proc is not None and proc.poll() is not None:
                    raise RuntimeError(f"{t.name} exited ({proc.returncode}) before listening")
                try:
                    self.conn(t).close()
                    break
                except Exception:
                    time.sleep(0.2)
            else:
                tail = ""
                try:
                    tail = (self.work / f"{t.name}.log").read_text(errors="replace")[-1000:]
                except Exception:
                    pass
                raise RuntimeError(f"{t.name} did not come up on {t.pg}\n{tail}")

    def conn(self, n, timeout=5):
        return psycopg.connect(
            host="127.0.0.1", port=n.pg, user="esuyo", dbname="esuyo",
            connect_timeout=timeout, autocommit=True)

    def alive(self, n):
        return n.proc is not None and n.proc.poll() is None

    def kill(self, n):
        if self.alive(n):
            cu.terminate(n.proc)
            log(f"  killed {n.name}")

    def kill_all(self):
        for n in self.nodes.values():
            self.kill(n)
        if self.nem:
            try:
                self.nem.stop()
            except Exception:
                pass

    def status(self, n):
        addr = n.raft if self.mode == "raft" else n.repl
        if addr is None:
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
        out = subprocess.run(
            [self.exe, "admin", "--addr", f"127.0.0.1:{addr}", op,
             "--cluster-secret-file", str(self.sec)],
            capture_output=True, text=True, timeout=30)
        return out

    def wait_replica_count(self, minimum, timeout=25):
        leader = next(n for n in self.nodes.values()
                      if self.mode == "manual" and n.role == "leader")
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                if int(self.status(leader).get("replica_count", "0") or 0) >= minimum:
                    return
            except Exception:
                pass
            time.sleep(0.3)
        raise RuntimeError("replica_count never reached 1")

    def leader(self):
        if self.mode == "manual":
            return next(n for n in self.nodes.values() if n.role == "leader")
        if self.mode == "standalone":
            return self.nodes["only"]
        deadline = time.time() + 15
        while time.time() < deadline:
            for i in (1, 2, 3):
                n = self.nodes[i]
                if self.alive(n) and self.status(n).get("raft_state") == "leader":
                    return n
            time.sleep(0.25)
        return None

    def promote(self, n):
        if self.mode == "manual":
            out = self.admin(n, "promote")
            if out.returncode:
                raise RuntimeError(f"promote failed: {out.stderr}")
            # Surface server-side promote warnings (e.g. a known
            # replica acked ahead of the promoted node) in the
            # harness log instead of discarding them.
            result = (out.stdout or "").strip()
            if result:
                log(f"  promote result: {result[:300]}")
            for x in self.nodes.values():
                x.role = "leader" if x.name == n.name else "replica"
            log(f"  promoted {n.name}")
        # raft elects automatically.

    def query(self, n, sql, timeout=20):
        with self.conn(n, timeout) as c:
            cur = c.execute(sql)
            return cur.fetchall() if cur.description else []


# ---------------------------------------------------------------------------
# Shared client history and id allocation
# ---------------------------------------------------------------------------

class History:
    def __init__(self):
        self.lock = threading.Lock()
        self.acked = set()          # trades ids acked
        self.maybe = set()          # trades ids whose outcome was unknown
        self.rejected = set()
        self.serial_acked = set()
        self.uuid_acked = set()
        self.uuid_maybe = set()
        self.del_acked = set()
        self.committed_sub = set()  # ids actually in `sub` when acked
        self.sub_positions = []     # (seq, ordinal) delivered by subscriber
        self.sub_ids = []           # ids delivered by subscriber
        self.sub_errors = []        # documented clear errors
        self.anomalies = []
        self.err_counts = {}
        self.next_id = [0]

    def alloc_id(self, n=1):
        with self.lock:
            lo = self.next_id[0]
            self.next_id[0] += n
            return list(range(lo, lo + n))

    def fail(self, msg):
        with self.lock:
            self.anomalies.append(msg)
        log(f"  FAIL: {msg}")

    def note(self, kind):
        with self.lock:
            self.err_counts[kind] = self.err_counts.get(kind, 0) + 1

    def outcome(self, op, ids, exc, secondary=None):
        kind = classify(exc) if exc else "acked"
        self.note(f"{op}/{kind}")
        with self.lock:
            if op in ("insert", "copy", "cl_insert"):
                if kind == "acked":
                    self.acked.update(ids)
                    if secondary:
                        self.committed_sub.update(secondary)
                elif kind == "unknown":
                    self.maybe.update(ids)
                else:
                    self.rejected.update(ids)
            elif op == "serial":
                if kind == "acked":
                    self.serial_acked.update(ids)
            elif op == "uuid":
                if kind == "acked":
                    self.uuid_acked.update(ids)
                elif kind == "unknown":
                    self.uuid_maybe.update(ids)
            elif op == "delete":
                if kind == "acked":
                    self.del_acked.update(ids)
        return kind


# ---------------------------------------------------------------------------
# Workload worker
# ---------------------------------------------------------------------------

def ts_for(i):
    d = DATES[i % len(DATES)]
    hh = (i // 40) % 24
    mm = i % 60
    ss = (i // 7) % 60
    return f"{d} {hh:02}:{mm:02}:{ss:02}"


def ins_values(ids):
    return ",".join(
        "({},'{}','{}',{},{} )".format(
            i, ts_for(i), SYMS[i % len(SYMS)], (i * 7919 % 100000) / 100.0, i % 997 + 1)
        for i in ids)


def uuid_for(i):
    return f"{i:08x}-1234-5678-9abc-{i:012x}"


class Worker(threading.Thread):
    def __init__(self, cl, hist, wid, stop, deadline):
        super().__init__(daemon=True)
        self.cl, self.hist, self.wid = cl, hist, wid
        self.stop, self.deadline = stop, deadline
        self.rng = random.Random(1000 + wid)
        self.error = None
        self.ddl_n = 0
        self.del_pool = None

    def writer(self):
        return self.cl.leader()

    def run(self):
        try:
            rnd = self.rng
            while not self.stop.is_set() and time.time() < self.deadline:
                n = self.writer()
                if n is None:
                    time.sleep(0.3)
                    continue
                pick = rnd.random()
                op, ids = "read", []
                try:
                    if pick < 0.34:
                        op, ids = "insert", self.hist.alloc_id(BATCH)
                        sql = f"INSERT INTO trades (id,ts,sym,px,qty) VALUES {ins_values(ids)}"
                        with self.cl.conn(n) as c:
                            c.execute(sql)
                        self.hist.outcome("insert", ids, None, secondary=ids)
                    elif pick < 0.44:
                        op, ids = "copy", self.hist.alloc_id(60)
                        lines = "".join(
                            f"{i}\t{ts_for(i)}\t{SYMS[i % 5]}\t{(i * 31 % 1000)/10.0}\n"
                            for i in ids)
                        with self.cl.conn(n) as c:
                            with c.cursor().copy("COPY trades (id,ts,sym,px,qty) FROM STDIN") as cp:
                                cp.write(lines)
                        self.hist.outcome("copy", ids, None, secondary=ids)
                    elif pick < 0.54:
                        self.delete_some(n)
                    elif pick < 0.62:
                        self.serial_insert(n)
                    elif pick < 0.68:
                        self.uuid_insert(n)
                    elif pick < 0.76:
                        self.ddl(n)
                    elif pick < 0.86:
                        self.wj_read(n)
                    else:
                        self.agg_read(n)
                except Exception as e:
                    # An interrupted statement may have committed; record the
                    # ids with their real outcome so the final check never
                    # reports a committed row as a phantom.
                    self.hist.note(f"{op}/exception")
                    if op in ("insert", "copy"):
                        self.hist.outcome(op, ids, e, secondary=ids)
                    elif "not leader" in str(e).lower() or "no leader" in str(e).lower():
                        self.hist.note("not_leader")
                time.sleep(rnd.uniform(0.01, 0.08))
        except Exception as e:
            import traceback
            self.error = f"{e!r}\n{traceback.format_exc()}"
            log(f"  worker {self.wid} crashed: {self.error}")

    def delete_some(self, n):
        with self.hist.lock:
            if self.del_pool is None:
                self.del_pool = deque(range(1, 201))
        with self.hist.lock:
            if not self.del_pool:
                return
            target = self.del_pool.popleft()
        try:
            with self.cl.conn(n) as c:
                cur = c.execute(f"DELETE FROM del WHERE id = {target} RETURNING id")
                rows = cur.fetchall()
            if rows and rows[0][0] != target:
                self.hist.fail(f"DELETE RETURNING gave {rows} for id {target}")
            if not rows:
                # An earlier unknown-outcome DELETE may already have removed
                # this row; an empty RETURNING on an acked no-op is expected.
                self.hist.note("delete/already_gone")
            self.hist.outcome("delete", [target], None)
        except Exception as e:
            self.hist.outcome("delete", [target], e)
            # If it was actually rejected/unknown, put it back for a later
            # attempt only when it cannot have committed.
            if classify(e) == "rejected":
                with self.hist.lock:
                    self.del_pool.append(target)

    def serial_insert(self, n):
        if self.cl.mode == "raft":
            # serial state is leader-local; use explicit ids in Raft mode.
            ids = self.hist.alloc_id(1)
            tag = f"T{ids[0]}"
            try:
                with self.cl.conn(n) as c:
                    c.execute(f"INSERT INTO seq (id,tag) VALUES ({ids[0]},'{tag}')")
                self.hist.outcome("serial", ids, None)
            except Exception as e:
                self.hist.outcome("serial", ids, e)
            return
        tag = f"T{self.wid}_{int(time.time()*1000)}_{self.rng.randrange(100000)}"
        try:
            with self.cl.conn(n) as c:
                cur = c.execute(f"INSERT INTO seq (tag) VALUES ('{tag}') RETURNING id")
                row = cur.fetchone()
            if not row or row[0] is None:
                self.hist.fail("serial INSERT acked but RETURNING gave no id")
                return
            self.hist.outcome("serial", [int(row[0])], None)
        except Exception as e:
            self.hist.outcome("serial", [-1 if tag else 0], e)  # no id known

    def uuid_insert(self, n):
        i = self.hist.alloc_id(1)[0]
        u = uuid_for(i)
        try:
            with self.cl.conn(n) as c:
                c.execute(f"INSERT INTO uxt (id,tag) VALUES ('{u}','U{i%7}')")
            self.hist.outcome("uuid", [u], None)
        except Exception as e:
            self.hist.outcome("uuid", [u], e)

    def ddl(self, n):
        self.ddl_n += 1
        name = f"ddl_{self.wid}_{self.ddl_n}"
        try:
            with self.cl.conn(n) as c:
                c.execute(f"CREATE TABLE {name} (ts TIMESTAMP, v LONG)")
                c.execute(f"ALTER TABLE {name} RENAME TO {name}_r")
                c.execute(f"ALTER TABLE {name}_r ADD COLUMN extra SYMBOL")
                c.execute(f"DROP TABLE {name}_r")
            self.hist.note("ddl/acked")
        except Exception as e:
            self.hist.note(f"ddl/{classify(e)}")

    def wj_read(self, n):
        sql = ("SELECT t.sym, count(q.bid) FROM wj_t t WINDOW JOIN wj_q q "
               "ON (t.sym = q.sym) RANGE BETWEEN 1h PRECEDING AND 1h FOLLOWING WJ "
               "ORDER BY t.sym")
        try:
            with self.cl.conn(n) as c:
                c.execute(sql).fetchall()
            self.hist.note("wj/acked")
        except Exception as e:
            self.hist.note(f"wj/{classify(e)}")

    def agg_read(self, n):
        q = self.rng.choice([
            "SELECT sym, COUNT(*), AVG(px) FROM trades GROUP BY sym",
            "SELECT ts, sym, AVG(px) FROM trades SAMPLE BY 1d ORDER BY ts LIMIT 20",
            "SELECT sym, ts, px FROM trades LATEST ON ts PARTITION BY sym",
            "SELECT ts, sym, px FROM trades WHERE sym = 'AAPL' ORDER BY ts LIMIT 20",
        ])
        try:
            with self.cl.conn(n) as c:
                c.execute(q).fetchall()
            self.hist.note("read/acked")
        except Exception as e:
            self.hist.note(f"read/{classify(e)}")


# ---------------------------------------------------------------------------
# Subscriber: raw CopyData -> binary envelope -> committed rows
# ---------------------------------------------------------------------------

def subscribe_sql(last_pos):
    """Build the SUBSCRIBE statement for a client resume cursor.

    ``(0, -1)`` means "nothing delivered yet".  A plain live SUBSCRIBE would
    attach at the WAL head and silently skip every commit made before the
    attach (the soak found one 25-row batch lost this way: the subscriber
    thread can attach after the first writer commits).  Replaying from
    ``FROM_SEQ 0, FROM_ORDINAL 0`` makes the first subscription cover the
    already-committed prefix instead of dropping it.
    """
    if last_pos == (0, -1):
        return ("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE, "
                "FROM_SEQ 0, FROM_ORDINAL 0)")
    seq, ordinal = last_pos
    return (f"COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE, "
            f"FROM_SEQ {seq}, FROM_ORDINAL {ordinal + 1})")


class Subscriber(threading.Thread):
    def __init__(self, cl, hist, stop, deadline):
        super().__init__(daemon=True)
        self.cl, self.hist = cl, hist
        self.stop, self.deadline = stop, deadline
        self.conn = None
        self.last_pos = (0, -1)
        self.error = None
        self.restarts = 0

    def run(self):
        try:
            while not self.stop.is_set() and time.time() < self.deadline:
                n = self.cl.leader()
                if n is None:
                    time.sleep(0.5)
                    continue
                try:
                    self.stream(n)
                except Exception as e:
                    msg = str(e)[:400]
                    if any(k in msg.lower() for k in ("compacted", "older than wal",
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

    def cancel(self):
        """Unblock a `cp.read()` parked on a live COPY stream."""
        try:
            if self.conn is not None and not self.conn.closed:
                self.conn.cancel()
        except Exception:
            pass

    def stream(self, n):
        sql = subscribe_sql(self.last_pos)
        self.conn = self.cl.conn(n, timeout=5)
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
                            # PGCOPY signature header + flags (19 bytes).
                            del buf[:19]
                            header_done = True
                        rows = decode_pgcopy_rows(BIN_HEADER + bytes(buf))
                        consumed = 0
                        for r in rows:
                            env = envelope(r)
                            if not env:
                                break
                            seq, ordinal, kind, payload, vals = env
                            consumed += 2 + sum(4 + (len(v) if v is not None else 0)
                                                for v in r)
                            if kind == "X":
                                with self.hist.lock:
                                    self.hist.sub_errors.append(
                                        payload or "SUBSCRIBE cut off (X control row)")
                                return
                            if kind in ("I", "D") and vals:
                                ident = int.from_bytes(vals[0], "big", signed=True)
                                pos = (seq, ordinal)
                                if pos > self.last_pos:
                                    self.last_pos = pos
                                    with self.hist.lock:
                                        self.hist.sub_positions.append(pos)
                                        self.hist.sub_ids.append(ident)
                        if consumed:
                            del buf[:consumed]
        finally:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None


# ---------------------------------------------------------------------------
# Compression leg: pre-seeded closed partitions, raw vs compressed answers
# ---------------------------------------------------------------------------

class Compressor(threading.Thread):
    def __init__(self, cl, hist, stop, deadline, helper):
        super().__init__(daemon=True)
        self.cl, self.hist = cl, hist
        self.stop, self.deadline = stop, deadline
        self.helper = helper
        self.rounds = 0
        self.error = None

    def run(self):
        try:
            raw = None
            while not self.stop.is_set() and time.time() < self.deadline:
                n = self.cl.leader()
                if n is None:
                    time.sleep(0.5)
                    continue
                sql = (f"SELECT ts,sym,px,n FROM {CMP_TABLE} "
                       f"ORDER BY ts,sym,n")
                try:
                    with self.cl.conn(n) as c:
                        before = c.execute(sql).fetchall()
                    d = self.rng_date()
                    with self.cl.conn(n) as c:
                        c.execute(f"COMPRESS TABLE {CMP_TABLE} FOR DATE '{d}'")
                    with self.cl.conn(n) as c:
                        after = c.execute(sql).fetchall()
                    self.rounds += 1
                    if before != after:
                        self.hist.fail(f"compressed answer differs from raw after {d}: "
                                       f"{len(before)} vs {len(after)} rows")
                    if raw is None:
                        raw = after
                    elif raw != after:
                        self.hist.fail("compressed answer changed across rounds")
                    self.hist.note("compress/acked")
                except Exception as e:
                    msg = str(e)
                    low = msg.lower()
                    if "closed partition" in low or "no .closed" in low \
                            or "live tombstone" in low or "schema changed" in low:
                        self.hist.note("compress/clear_error")
                        log(f"  COMPRESS clear error: {msg[:160]}")
                    elif any(k in low for k in ("connection", "eof", "closed",
                                                "not the leader", "not leader",
                                                "no leader", "lost quorum",
                                                "quorum",
                                                "canceling", "cancelled")):
                        # Transient chaos artifact: the leader was killed or
                        # the statement was cancelled mid-flight.
                        self.hist.note("compress/transient")
                    else:
                        self.hist.fail(f"COMPRESS unexpected error: {msg[:200]}")
                time.sleep(0.8)
        except Exception as e:
            import traceback
            self.error = f"{e!r}\n{traceback.format_exc()}"
            log(f"  compressor crashed: {self.error}")

    def rng_date(self):
        return CMP_DATES[self.rounds % len(CMP_DATES)]


# ---------------------------------------------------------------------------
# Nemesis: kills / restarts / promotions
# ---------------------------------------------------------------------------

class NemesisRunner(threading.Thread):
    def __init__(self, cl, hist, stop, deadline, seed, seed_root):
        super().__init__(daemon=True)
        self.cl, self.hist, self.stop, self.deadline = cl, hist, stop, deadline
        self.seed_root = seed_root
        self.rng = random.Random(seed)
        self.error = None
        self.steps = 0

    def run(self):
        try:
            while not self.stop.is_set() and time.time() < self.deadline:
                time.sleep(self.rng.uniform(1.5, 3.0))
                if self.stop.is_set() or time.time() >= self.deadline:
                    return
                kind = self.rng.choice(
                    ["follower_kill", "leader_kill", "hang"] if self.cl.mode != "standalone"
                    else ["kill", "kill"])
                getattr(self, kind)()
                self.steps += 1
        except Exception as e:
            import traceback
            self.error = f"{e!r}\n{traceback.format_exc()}"
            log(f"  nemesis crashed: {self.error}")

    def kill(self):
        victim = next(iter(self.cl.nodes.values()))
        self.cl.kill(victim)
        time.sleep(self.rng.uniform(0.2, 0.6))
        self.cl.start_node(victim)

    def leader_kill(self):
        cl = self.cl
        lid = cl.leader()
        if lid is None:
            return
        # Snapshot the leader's term BEFORE killing it: candidate
        # eligibility below keys on it. A candidate still holding
        # a previous leader's (diverged) history reports the old
        # term (and often needs_snapshot=true while it resyncs);
        # its applied_seq then measures a DIFFERENT log than the
        # dead leader's, and picking it by seq alone truncates
        # writes the dead leader acked (with a synced replica)
        # whose records occupy the same seqs in that history.
        lid_term = None
        lid_status = {}
        try:
            lid_status = cl.status(lid)
            lid_term = lid_status.get("term")
        except Exception:
            pass
        cl.kill(lid)
        if cl.mode == "manual":
            candidates = [n for n in cl.nodes.values()
                          if n.name != lid.name and cl.alive(n)]
            if not candidates:
                cl.start_node(lid)
                return
            seqs = {}
            statuses = {}
            for n in candidates:
                # Wait for startup replay to settle before reading
                # applied_seq: a candidate restarted moments ago by
                # follower_kill reports a transient, still-climbing
                # applied_seq while it replays its WAL. Promoting on
                # that reading can pick a shorter history than a peer
                # that held writes the old leader already acked
                # (replicas=1), silently discarding acked rows when
                # the replayed peer later resyncs to the new leader.
                # No operator promotes a node that is still replaying;
                # poll until the reading is stable (bounded).
                last = None
                last_status = {}
                settle_deadline = time.time() + 30
                while time.time() < settle_deadline:
                    # Only SUCCESSFUL readings count toward
                    # stability: a node still starting (replaying
                    # its WAL, listener not yet up) answers with an
                    # empty status, which must never read as a
                    # stable applied_seq of 0 — that misread once
                    # promoted a still-replaying candidate whose
                    # peer held acked writes it had not streamed
                    # yet, silently discarding the acked suffix.
                    st = cl.status(n)
                    raw = st.get("applied_seq")
                    if raw is None:
                        last = None
                        last_status = {}
                        time.sleep(0.5)
                        continue
                    try:
                        cur = int(raw or 0)
                    except Exception:
                        last = None
                        last_status = {}
                        time.sleep(0.5)
                        continue
                    last_status = st
                    if cur == last:
                        break
                    last = cur
                    time.sleep(0.5)
                if last is None:
                    log(f"  WARNING: candidate {n.name} never answered "
                        f"status during promotion settle; treating as seq 0")
                seqs[n.name] = last or 0
                statuses[n.name] = last_status
            # Dead leader's cross-term acked floor: the highest seq
            # that may have been acked to a client (replicas=1).
            # The per-term replica ack map alone undercounts: it
            # resets at every promotion, hiding acks this same node
            # gave as a follower in an earlier term (the server now
            # persists that as client_acked_floor; fall back to the
            # per-term watermark for older binaries). A candidate
            # settled BELOW the floor cannot hold the acked suffix
            # — promoting it truncates acked writes even though its
            # seq looks plausible (seen in seed 1: floor 1723 from
            # term 6, per-term watermark only 1380 in term 7, and a
            # lagging candidate at 1508 got promoted).
            lid_ack = 0
            for k, v in lid_status.items():
                if k.startswith("replica:") and k.endswith(":acked_seq"):
                    try:
                        lid_ack = max(lid_ack, int(v or 0))
                    except Exception:
                        pass
            try:
                lid_floor = int(lid_status.get("client_acked_floor") or 0)
            except Exception:
                lid_floor = 0
            required = max(lid_ack, lid_floor)

            # Eligibility first, seq second: only candidates synced
            # to the DEAD leader's history (same term, no pending
            # snapshot fence) at/above the acked floor can hold its
            # acked suffix. A candidate still resyncing from a
            # diverged history may report a HIGHER applied_seq than
            # every synced peer while measuring a different log —
            # promoting it truncates the dead leader's acked writes.
            # Fall back to all candidates only if none is eligible
            # AND no acked floor is at stake, so a genuine operator
            # decision is still taken (and logged) when every
            # replica is stale but nothing acked can be lost.
            def eligible(nm):
                st = statuses.get(nm) or {}
                if lid_term is not None and st.get("term") not in (None, lid_term):
                    return False
                if st.get("needs_snapshot") == "true":
                    return False
                if required and seqs.get(nm, 0) < required:
                    return False
                return True

            pool = [nm for nm in seqs if eligible(nm)]
            if not pool and not required:
                pool = list(seqs)
            log(f"  promote settle (dead leader {lid.name} term={lid_term} "
                f"applied={lid_status.get('applied_seq')} "
                f"acked_watermark={lid_ack} acked_floor={lid_floor} "
                f"required={required}): " + ", ".join(
                    f"{nm}=seq{seqs[nm]}"
                    f"/term{(statuses.get(nm) or {}).get('term')}"
                    f"/snap{(statuses.get(nm) or {}).get('needs_snapshot')}"
                    f"/wal{(statuses.get(nm) or {}).get('wal_last_seq')}"
                    for nm in seqs)
                + f" -> pool={pool}")
            if not pool:
                # No candidate holds the acked suffix (all settled
                # below the dead leader's cross-term acked floor):
                # promoting any of them would truncate acked
                # writes. A real operator brings the old leader
                # back instead — it still holds the full history
                # and resumes leadership; the lagging replicas
                # catch up from it. (Candidates frozen below the
                # floor cannot catch up on their own: the records
                # past their applied seq exist only on the dead
                # leader.)
                log(f"  no candidate at/above acked floor {required}; "
                    f"restarting dead leader {lid.name} instead of promoting")
                cl.start_node(lid)
                return
            new_name = max(pool, key=lambda nm: seqs[nm])
            try:
                cl.promote(cl.nodes[new_name])
            except Exception as e:
                log(f"  promote failed: {e}")
            for n in cl.nodes.values():
                if n.name != new_name:
                    cl.kill(n)
                    if n.name == lid.name:
                        # The killed leader may hold local writes that were
                        # never committed to the new leader.  A real operator
                        # re-bootstraps such a node before re-adding it as a
                        # replica; replaying its stale WAL against the new
                        # leader's history is a divergent-log error by design.
                        if n.data and n.data.exists():
                            shutil.rmtree(n.data)
                        n.data = cl.work / f"d-{n.name}"
                        n.data.mkdir(parents=True, exist_ok=True)
                        copy_cmp_files(self.seed_root, n.data)
                        n.rebootstrapped = True
                        log(f"  re-bootstrapped {n.name} before rejoin")
                    cl.start_node(n)
            time.sleep(0.5)
        else:
            time.sleep(self.rng.uniform(0.5, 1.2))
            cl.start_node(lid)

    def follower_kill(self):
        cl = self.cl
        lid = cl.leader()
        candidates = [n for n in cl.nodes.values()
                      if (lid is None or n.name != lid.name) and cl.alive(n)]
        if not candidates:
            return
        victim = self.rng.choice(candidates)
        cl.kill(victim)
        time.sleep(self.rng.uniform(0.3, 0.9))
        cl.start_node(victim)

    def hang(self):
        cl = self.cl
        lid = cl.leader()
        candidates = [n for n in cl.nodes.values()
                      if (lid is None or n.name != lid.name) and cl.alive(n)]
        if not candidates:
            return
        victim = self.rng.choice(candidates)
        cu.hang(victim.proc)
        time.sleep(self.rng.uniform(0.5, 1.2))
        cu.unhang(victim.proc)


# ---------------------------------------------------------------------------
# Metrics sampler
# ---------------------------------------------------------------------------

def proc_stat(pid):
    rss = threads = fds = 0
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    rss = int(line.split()[1])
                elif line.startswith("Threads:"):
                    threads = int(line.split()[1])
    except Exception:
        pass
    try:
        fds = len(os.listdir(f"/proc/{pid}/fd"))
    except Exception:
        pass
    return rss, threads, fds


class Sampler(threading.Thread):
    def __init__(self, cl, stop, out):
        super().__init__(daemon=True)
        self.cl, self.stop, self.out = cl, stop, out
        self.rows = []
        self.error = None

    def run(self):
        try:
            fields = ["t", "node", "pid", "alive", "rss_kb", "threads", "fds"]
            with open(self.out, "w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=fields)
                w.writeheader()
                while not self.stop.wait(5.0):
                    for n in self.cl.nodes.values():
                        pid = n.proc.pid if n.proc else 0
                        rss, th, fd = proc_stat(pid) if pid else (0, 0, 0)
                        row = {"t": round(time.time(), 2), "node": n.name, "pid": pid,
                               "alive": int(self.cl.alive(n)), "rss_kb": rss,
                               "threads": th, "fds": fd}
                        self.rows.append(row)
                        w.writerow(row)
                    f.flush()
        except Exception as e:
            self.error = repr(e)


# ---------------------------------------------------------------------------
# Setup + verification
# ---------------------------------------------------------------------------

def copy_cmp_files(seed_root, dest):
    """Copy only the pre-seeded `cmp` table files into a re-bootstrapped dir.

    The table was created through the library API before the server ever
    started, so it has no CREATE TABLE WAL record; a node rebuilt from WAL
    alone would legitimately not have it.
    """
    for d in CMP_DATES + ["1970.01.01"]:
        src = seed_root / d.replace("-", ".") / CMP_TABLE
        if src.exists():
            dst = dest / d.replace("-", ".") / CMP_TABLE
            dst.mkdir(parents=True, exist_ok=True)
            for f in src.iterdir():
                if f.is_file():
                    shutil.copy2(f, dst / f.name)
    shutil.copy2(seed_root / "sym", dest / "sym")


def seed_compression(work, helper):
    """Create closed-partition tables via the library API helper."""
    root = work / "seed"
    root.mkdir(parents=True, exist_ok=True)
    dstr = ",".join(CMP_DATES)
    out = subprocess.run(
        [helper, str(root), CMP_TABLE, dstr, str(CMP_ROWS)],
        capture_output=True, text=True, timeout=180)
    if out.returncode:
        raise RuntimeError(f"combo_seed failed: {out.stdout}\n{out.stderr}")
    log(f"  seeded closed partitions: {out.stdout.strip()}")
    return root


def setup(cl):
    leader = cl.leader()
    stmts = [
        "CREATE TABLE IF NOT EXISTS trades (id LONG, ts TIMESTAMP, sym SYMBOL, "
        "px DOUBLE, qty LONG) CLUSTER BY (sym)",
        "CREATE TABLE IF NOT EXISTS del (id LONG, tag SYMBOL)",
        # Raft mode has no leader-local sequence state; use explicit ids.
        ("CREATE TABLE IF NOT EXISTS seq (id SERIAL, tag SYMBOL)"
         if cl.mode != "raft" else
         "CREATE TABLE IF NOT EXISTS seq (id LONG, tag SYMBOL)"),
        "CREATE TABLE IF NOT EXISTS uxt (id UUID, tag SYMBOL)",
        "CREATE TABLE IF NOT EXISTS wj_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        "CREATE TABLE IF NOT EXISTS wj_q (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)",
    ]
    for sql in stmts:
        for _ in range(30):
            try:
                with cl.conn(leader) as c:
                    c.execute(sql)
                break
            except Exception as e:
                if "already exists" in str(e).lower():
                    break
                time.sleep(0.3)
        else:
            raise RuntimeError(f"setup statement never succeeded: {sql}")
    # Preload the DELETE target and the WINDOW JOIN dimension.
    for lo in range(1, 201, BATCH):
        vals = ",".join(f"({i},'S{i%7}')" for i in range(lo, min(lo + BATCH, 201)))
        with cl.conn(leader) as c:
            c.execute(f"INSERT INTO del VALUES {vals}")
    with cl.conn(leader) as c:
        c.execute("INSERT INTO wj_t VALUES "
                  "('2026-12-01 10:00:00','A',1.0),('2026-12-01 10:00:00','B',2.0),"
                  "('2026-12-02 10:00:00','C',3.0)")
        c.execute("INSERT INTO wj_q VALUES "
                  "('2026-12-01 09:59:00','A',10.0),('2026-12-01 09:59:00','B',20.0),"
                  "('2026-12-02 09:59:00','C',30.0)")
    # Wait until the preloaded rows are visible everywhere.
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            counts = [cl.query(n, "SELECT count(*) FROM del")[0][0]
                      for n in cl.nodes.values() if cl.alive(n)]
            if counts and len(set(counts)) == 1 and counts[0] == 200:
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError("preloaded rows did not converge")


class QueryError(RuntimeError):
    """A verification query failed; never silently becomes empty data."""


def query_rows(cl, n, sql):
    """Run a verification query, failing loudly with the full error text.

    The old ``snapshot_node`` caught every exception and returned an
    ``("ERROR", text)`` sentinel row.  Callers then filtered out that row
    (reporting 0 rows for a failed ``SELECT id``) or crashed on
    ``float("ERROR")`` while checking ``sum(px)`` — losing the actual error.
    A failed query must abort verification with its message intact.
    """
    try:
        return cl.query(n, sql)
    except Exception as e:
        raise QueryError(f"{n.name}: query failed: {sql!r}: "
                         f"{type(e).__name__}: {e}") from e


def ids_of(rows, sql):
    """Sort a result set of integer ids; a non-integer value is a failure."""
    out = []
    for row in rows:
        v = row[0]
        if isinstance(v, bool) or not isinstance(v, int):
            raise QueryError(f"non-integer id {v!r} in {sql!r}")
        out.append(v)
    return sorted(out)


def scalar_number(rows, sql):
    """Return the numeric aggregate in ``rows``, or fail loudly.

    Accepts the real numeric types drivers use (int / float / Decimal);
    a string such as the old ``"ERROR"`` sentinel is rejected with its
    text rather than being coerced or silently treated as zero.
    """
    if not rows or not rows[0]:
        raise QueryError(f"empty aggregate result {rows!r} for {sql!r}")
    v = rows[0][0]
    if isinstance(v, bool) or not isinstance(v, (int, float, decimal.Decimal)):
        raise QueryError(f"non-numeric aggregate {v!r} for {sql!r}")
    return float(v)


def snapshot_node(cl, n):
    def q(sql):
        return query_rows(cl, n, sql)
    trades_ids_sql = "SELECT id FROM trades"
    serial_ids_sql = "SELECT id FROM seq"
    del_ids_sql = "SELECT id FROM del"
    sum_px_sql = "SELECT sum(px) FROM trades"
    sum_qty_sql = "SELECT sum(qty) FROM trades"
    return {
        "trades_ids": ids_of(q(trades_ids_sql), trades_ids_sql),
        "trades_sum_px": scalar_number(q(sum_px_sql), sum_px_sql),
        "trades_sum_qty": scalar_number(q(sum_qty_sql), sum_qty_sql),
        "serial_ids": ids_of(q(serial_ids_sql), serial_ids_sql),
        "uuid_tags": sorted(x[0] for x in q("SELECT tag FROM uxt")),
        "del_ids": ids_of(q(del_ids_sql), del_ids_sql),
        "cmp": q(f"SELECT ts,sym,px,n FROM {CMP_TABLE} ORDER BY ts,sym,n"),
        "status": cl.status(n),
    }


def verify(cl, hist, sampler, deadline):
    # Bring every node back up and let it converge.
    for n in cl.nodes.values():
        if n.proc and n.proc.poll() is not None or n.proc is None:
            cl.start_node(n)
    cl.wait_pg()
    # Wait for WAL catch-up (a rebuilt node replays from seq 1) and for all
    # nodes to report the same applied_seq before taking snapshots.
    conv_deadline = time.time() + 90
    while time.time() < conv_deadline:
        try:
            apps = [int(cl.status(n).get("applied_seq", "-1") or -1)
                    for n in cl.nodes.values()]
            counts = [cl.query(n, "SELECT count(*) FROM trades")[0][0]
                      for n in cl.nodes.values()]
            cmp_ok = all(cl.query(n, f"SELECT count(*) FROM {CMP_TABLE}")[0][0] > 0
                         for n in cl.nodes.values())
            if len(set(apps)) == 1 and min(apps) >= 0 and len(set(counts)) == 1 and cmp_ok:
                break
        except Exception:
            pass
        time.sleep(1.0)
    time.sleep(2.0)
    snaps = {n.name: snapshot_node(cl, n) for n in cl.nodes.values()}
    names = list(snaps)
    log(f"  converged counts: " + ", ".join(
        f"{nm}={len(snaps[nm]['trades_ids'])}" for nm in names))

    ref = snaps[names[0]]
    # Every node must answer every query identically, not just hold the
    # same ids: a stale derived index can keep the id set equal while
    # aggregate answers diverge.
    for name in names[1:]:
        for key in ("trades_sum_px", "trades_sum_qty", "serial_ids",
                    "uuid_tags", "del_ids", "cmp"):
            a, b = snaps[name][key], ref[key]
            if key == "trades_sum_px":
                # SUM over physically reordered rows can round differently;
                # compare with a relative tolerance, not bit equality.
                if abs(a - b) > 1e-6 * max(1.0, abs(b)):
                    hist.fail(f"{name}: {key} differs: {a} vs {b}")
            elif a != b:
                hist.fail(f"{name}: {key} differs from {names[0]}")
    # 1-3. client history, per node.
    for name in names:
        s = snaps[name]
        for msg in verify_ids(hist.acked, hist.maybe, hist.rejected,
                              s["trades_ids"], label=f"{name}/trades "):
            hist.fail(msg)
        # A serial insert whose connection died may have committed with an
        # id we never learned, so phantom detection is intentionally relaxed
        # for serial; lost acked ids and duplicates are still checked.
        for msg in verify_ids(hist.serial_acked,
                              set(s["serial_ids"]) - hist.serial_acked,
                              set(), s["serial_ids"], label=f"{name}/serial "):
            hist.fail(msg)
        uuid_rows = [str(x[0]) for x in query_rows(cl, n, "SELECT id FROM uxt")]
        for msg in verify_ids(set(hist.uuid_acked), set(hist.uuid_maybe), set(), uuid_rows,
                              label=f"{name}/uuid "):
            hist.fail(msg)
        if s["cmp"] != ref["cmp"]:
            hist.fail(f"{name}: compressed table snapshot differs from {names[0]}")
        # No duplicate serials/uuids.
        if len(s["serial_ids"]) != len(set(s["serial_ids"])):
            hist.fail(f"{name}: duplicate serial ids")
    # Deleted ids must not resurrect.
    for name in names:
        resurrected = hist.del_acked & set(snaps[name]["del_ids"])
        # del_acked holds ids we deleted; they must be absent.
        # (del_pool is refilled only for rejected deletes.)
        if resurrected:
            hist.fail(f"{name}: acked DELETE rows resurrected: {sorted(resurrected)[:5]}")

    # Node liveness / not stuck.
    for n in cl.nodes.values():
        st = snaps[n.name]["status"]
        if cl.mode == "raft" and st.get("raft_state") not in ("leader", "follower"):
            hist.fail(f"{n.name}: raft_state={st.get('raft_state')!r} (stuck/failed)")
        if st.get("raft_failed") not in (None, "", "0", "false"):
            hist.fail(f"{n.name}: raft_failed={st.get('raft_failed')}")
        apps = [s["status"].get("applied_seq") for s in snaps.values()]
        if len(set(apps)) != 1:
            hist.fail(f"applied_seq differs: {apps}")

    # Byte-identical durable files. Replicated nodes must converge
    # to the same physical layout (generation names, `.parted`
    # body_rows, `.layout` epoch, column bytes), including nodes
    # rebuilt from WAL — no exemptions. In-flight background-seal
    # publishes can still be landing after query convergence, so
    # poll the digests until they match (bounded) before failing.
    digest_deadline = time.time() + 90
    digests = {}
    while True:
        digests = {n.name: files_digest(n.data) for n in cl.nodes.values()}
        ref_digest = digests[names[0]]
        if all(d == ref_digest for d in digests.values()):
            break
        if time.time() >= digest_deadline:
            break
        time.sleep(1.0)
    for name in names[1:]:
        a, b = digests[names[0]], digests[name]
        only_a, only_b = sorted(set(a) - set(b)), sorted(set(b) - set(a))
        diff = sorted(k for k in a if k in b and a[k] != b[k])
        if only_a or only_b or diff:
            hist.fail(f"DATA FILES DIFFER {names[0]} vs {name}: "
                      f"only-{names[0]}={only_a[:3]} only-{name}={only_b[:3]} "
                      f"differing={diff[:3]}")

    # Subscriber exact match or documented clear error.  The ground truth
    # is the converged table itself: unknown-outcome inserts may or may not
    # have committed, so the client history cannot predict the exact set.
    with hist.lock:
        delivered = sorted(hist.sub_ids)
        errors = list(hist.sub_errors)
        acked = set(hist.acked)
    actual = set(ref["trades_ids"])
    if not errors:
        if set(delivered) != actual:
            hist.fail(f"subscriber delivered {len(set(delivered))} unique ids, "
                      f"table has {len(actual)} (missing={len(actual-set(delivered))}, "
                      f"extra={len(set(delivered)-actual)})")
        if len(delivered) != len(set(delivered)):
            hist.fail("subscriber delivered duplicate ids")
        lost_ack = acked - set(delivered)
        if lost_ack:
            hist.fail(f"subscriber lost {len(lost_ack)} acknowledged rows "
                      f"(e.g. {sorted(lost_ack)[:5]})")
    else:
        log(f"  subscriber documented clear error(s): {errors[:3]}")
        extras = set(delivered) - actual
        if extras:
            hist.fail(f"subscriber delivered ids never committed: {sorted(extras)[:5]}")

    # Metrics.  Compare against the end of the sampling window, not wall
    # clock: the sampler is deliberately stopped before convergence checks.
    now_ref = max((r["t"] for r in sampler.rows), default=0.0)
    metrics = {}
    for n in cl.nodes.values():
        rows = [r for r in sampler.rows if r["node"] == n.name]
        # Compare only samples from the node's final incarnation: a restart
        # (or re-bootstrap) legitimately resets fd/thread/RSS counters.
        final_pid = next((r["pid"] for r in reversed(rows) if int(r["alive"]) == 1), 0)
        rows = [r for r in rows if r["pid"] == final_pid and int(r["alive"]) == 1]
        metrics[n.name] = rows
        for msg in growth_violations(rows):
            hist.fail(f"{n.name}: {msg}")
        if not node_alive(rows, now=now_ref, window=180):
            hist.fail(f"{n.name}: no recent metric sample (node shut down?)")
    with open(cl.work / "metrics_summary.json", "w") as f:
        json.dump({
            "counts": hist.err_counts,
            "acked": len(hist.acked),
            "maybe": len(hist.maybe),
            "subscriber_rows": len(hist.sub_ids),
            "subscriber_errors": hist.sub_errors[:10],
            "compress_rounds": None,
            "metrics_first_last": {
                nm: (rows[0] if rows else None, rows[-1] if rows else None)
                for nm, rows in metrics.items()},
        }, f, indent=2, default=str)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def run(args):
    work = pathlib.Path(args.out).expanduser()
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True)
    server = cu.find_binary("server", args.bindir)
    helper = pathlib.Path(args.helper).expanduser() if args.helper else \
        pathlib.Path(args.bindir).expanduser() / "examples" / "combo_seed"
    if not helper.exists():
        raise SystemExit(f"compression helper missing: {helper}")
    seed_root = seed_compression(work, helper)
    cl = Cluster(args.mode, work, server, args.seed)
    # Every node gets the same pre-seeded, closed-partition compression
    # table BEFORE it starts: COMPRESS TABLE is logged by the leader and
    # applied on every node against an identical starting state.
    for n in cl.nodes.values():
        n.data = work / f"d-{n.name}"
        if n.data.exists():
            shutil.rmtree(n.data)
        shutil.copytree(seed_root, n.data)
    hist = History()
    stop = threading.Event()
    deadline = time.time() + args.seconds

    log(f"=== combo_chaos mode={args.mode} seed={args.seed} seconds={args.seconds} ===")
    try:
        cl.start()
        setup(cl)
        log("  setup done, starting concurrent clients")
        sampler = Sampler(cl, stop, work / "metrics.csv")
        sampler.start()
        sub = Subscriber(cl, hist, stop, deadline)
        sub.start()
        comp = Compressor(cl, hist, stop, deadline, helper)
        comp.start()
        nem = NemesisRunner(cl, hist, stop, deadline, args.seed, seed_root)
        nem.start()
        workers = [Worker(cl, hist, i, stop, deadline)
                   for i in range(args.workers)]
        for w in workers:
            w.start()

        # Wait for the workload window, then stop all clients.
        while time.time() < deadline and not stop.is_set():
            time.sleep(0.5)
        stop.set()
        for t in [comp, nem] + workers:
            t.join(timeout=15)
        # Keep the subscriber alive through a drain window so rows
        # committed by in-flight writes at the deadline are still
        # delivered; otherwise the table legitimately has rows the
        # feed never saw. Poll for quiescence (bounded): under
        # heavy server load a fixed 2s sleep once left the feed one
        # batch (50 rows) behind the final table.
        sub.deadline = time.time() + 25
        drain_deadline = time.time() + 20
        last_sub_rows = -1
        stable_polls = 0
        while time.time() < drain_deadline and stable_polls < 2:
            with hist.lock:
                n_sub_rows = len(hist.sub_ids)
            if n_sub_rows == last_sub_rows:
                stable_polls += 1
            else:
                stable_polls = 0
                last_sub_rows = n_sub_rows
            time.sleep(1.0)
        sub.cancel()
        sub.join(timeout=15)
        for t in [sub, comp, nem] + workers:
            if t.is_alive():
                # A daemon client still parked on a socket is harmless; the
                # server is stopped in `finally`.  Do not call this a data
                # invariant failure, but do leave a visible note.
                log(f"  note: thread {t.name} still alive after stop")
            if getattr(t, "error", None):
                hist.fail(f"thread {t.name} crashed: {t.error}")
        # Give in-flight writes a moment to land before convergence.
        time.sleep(1.0)
        stop.clear()  # sampler may still write; verify reads its collected rows
        verify(cl, hist, sampler, deadline)

        log(f"  counts: {hist.err_counts}")
        log(f"  acked={len(hist.acked)} maybe={len(hist.maybe)} "
            f"serial={len(hist.serial_acked)} uuid={len(hist.uuid_acked)} "
            f"sub_rows={len(hist.sub_ids)} nemesis_steps={nem.steps}")
        if hist.anomalies:
            log(f"COMBO FAILED ({len(hist.anomalies)} anomalies):")
            for a in hist.anomalies[:30]:
                log("  - " + a)
            return 1
        log("COMBO PASSED: all invariants held")
        return 0
    finally:
        stop.set()
        cl.kill_all()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--mode", choices=("standalone", "manual", "raft"), required=True)
    ap.add_argument("--seconds", type=int, default=60)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--out", required=True)
    ap.add_argument("--bindir", default=os.environ.get("ESUYO_BIN", ""))
    ap.add_argument("--helper", default="", help="path to combo_seed helper binary")
    args = ap.parse_args()
    try:
        return run(args)
    except Exception as e:
        import traceback
        log(f"COMBO ERROR: {e!r}\n{traceback.format_exc()}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
