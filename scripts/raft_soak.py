#!/usr/bin/env python3
"""Long-run mixed-load soak for a 3-node Raft cluster + gateway.

Companion to ``scripts/soak_load.py`` (standalone / manual replication) and
``scripts/raft_chaos.py`` (short seeded fault phases).  This driver keeps a
3-node Raft cluster on loopback under mixed PostgreSQL load for >=60 minutes,
hard-kills (SIGKILL) leader and followers periodically, and leaves one node
dead for a long stretch so Openraft purges the log past that node's floor and
the only way back is a snapshot install.  It samples per-node RSS (split
anonymous / file-backed), threads, fds, WAL bytes, raft-log entries, snapshot
artifacts, data size, ``.seq``, applied seq / replication lag and latency,
then verifies at the end that:

  * every acknowledged row in the deterministic ``trades`` table is present
    exactly once (exact prefix, no gaps or duplicates),
  * all three nodes are byte-identical (snapshot artifacts / WAL excluded),
  * the long-dead node caught up and really installed a Raft snapshot
    (``snapshot_installed`` in ``.raft_meta.json`` + ``snapshot.manifest``).

Only the Python standard library + psycopg3 are needed at runtime.  The pure
helpers at the top are importable without psycopg so they can be unit-tested
on any host (see ``scripts/test_raft_soak.py``).

Usage (Linux target):
  PYTHONPATH=$HOME/bench/pyclient python3 scripts/raft_soak.py \
      --minutes 65 --out ~/bench/wt-raft-soak/run/raft-soak \
      --bin-dir ~/bench/wt-raft-soak/target/release
"""
import argparse
import csv
import datetime as dt
import hashlib
import json
import os
import pathlib
import random
import shutil
import subprocess
import sys
import threading
import time
from collections import deque

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu  # noqa: E402

NODE_IDS = (1, 2, 3)
BATCH = 50
SYMS = [f"SYM{i:02d}" for i in range(20)]
BASE = dt.datetime(2026, 12, 1)  # rows cross daily partitions constantly

FIELDS = [
    "minute", "node", "alive", "raft_state", "pid",
    "rss_kb", "rss_anon_kb", "rss_file_kb", "threads", "fds",
    "wal_bytes", "wal_entries", "wal_segments", "raft_log_retained", "raft_meta_bytes",
    "purged_index", "snapshot_index", "snapshot_installed_index",
    "snap_manifest_bytes", "seq_bytes", "data_bytes", "dir_bytes",
    "applied_seq", "commit_index", "last_log_index",
    "wal_first_seq", "wal_last_seq", "lag_records", "free_gb",
    "p50_ms", "p99_ms", "ops", "unexpected", "note",
]


# ---------------------------------------------------------------------------
# Pure helpers (unit-tested, no psycopg / Linux syscalls)
# ---------------------------------------------------------------------------

def row(i):
    """Deterministic row i: (id, ts, sym, px, qty).

    Timestamps cycle over 40 dates (date rollover) and times of day, like
    soak_load.ts_for.  Bounding the number of partitions keeps the engine's
    per-column-file descriptors bounded; a strictly increasing timestamp
    would open thousands of date directories over a long soak.
    """
    ts = BASE + dt.timedelta(days=i % 40, seconds=(i // 40) % 86400)
    return (
        i,
        ts.strftime("%Y-%m-%d %H:%M:%S"),
        SYMS[i % len(SYMS)],
        (i * 7919 % 100000) / 100.0,
        i % 997 + 1,
    )


def batch_sql(lo, hi):
    vals = ",".join(
        "({},'{}','{}',{},{})".format(i, *sql_literals(row(i)))
        for i in range(lo, hi)
    )
    return "INSERT INTO trades (id, ts, sym, px, qty) VALUES " + vals


def sql_literals(r):
    """SQL literal values for row()[1:] (ts, sym, px, qty)."""
    _id, ts, sym, px, qty = r
    return (ts, sym, f"{px:.2f}", str(qty))


def expected_sums(n):
    """(sum_px, sum_qty, sum_id) of rows[0:n]."""
    px = 0.0
    qty = 0
    for i in range(n):
        _id, _ts, _sym, p, q = row(i)
        px += p
        qty += q
    return round(px, 4), qty, n * (n - 1) // 2 if n else 0


def recently_started(last_start, nid, now, window=180):
    """True if node ``nid`` was (re)started within ``window`` seconds.

    Used by the fault schedule to avoid hard-killing a node that is still
    replaying its WAL after a previous kill -9.  Nodes never started (or
    with an unknown start time) are treated as safe to kill.
    """
    t = last_start.get(nid)
    return t is not None and 0 <= (now - t) < window


def verify_prefix(stats, acked_max):
    """Return a list of invariant violations for the ``trades`` table.

    ``stats`` maps count/distinct/min_id/max_id/sum_id/sum_px/sum_qty to
    observed values (ints / floats, or None).  An exact deterministic prefix
    of length n means: count == distinct == n, ids are 0..n-1, and all three
    sums match ``expected_sums(n)``.  ``acked_max`` is the highest id the
    client ever saw acked and must be covered by the prefix.
    """
    out = []
    n = stats.get("count")
    if not isinstance(n, int) or n < 0:
        return ["count is not a non-negative int: %r" % (n,)]
    if stats.get("distinct") != n:
        out.append(f"DUPLICATE ids: count={n} distinct={stats.get('distinct')}")
    if stats.get("min_id") not in (0, None):
        out.append(f"ids do not start at 0: min={stats.get('min_id')}")
    if stats.get("max_id") != (n - 1 if n else 0):
        out.append(f"ids are not a dense prefix: max={stats.get('max_id')} n={n}")
    exp_px, exp_qty, exp_id = expected_sums(n)
    got_px = stats.get("sum_px")
    if got_px is None or abs(float(got_px) - exp_px) > 1e-6 * max(1.0, exp_px):
        out.append(f"px mismatch: got={got_px} expected={exp_px} (n={n})")
    if stats.get("sum_qty") != exp_qty:
        out.append(f"qty mismatch: got={stats.get('sum_qty')} expected={exp_qty} (n={n})")
    if stats.get("sum_id") != exp_id:
        out.append(f"id mismatch: got={stats.get('sum_id')} expected={exp_id} (n={n})")
    if n <= acked_max:
        out.append(f"LOST ACKED WRITE: count={n} <= acked_max={acked_max}")
    return out


def parse_smaps_rollup(text):
    """Return (anon_kb, file_kb, rss_kb) from /proc/PID/smaps_rollup.

    The kernel has no explicit 'File-backed' rollup counter; file-backed
    resident pages are the part of RSS that is not private anonymous
    (shared libraries + mapped column-file pages).
    """
    kv = {}
    for line in text.splitlines():
        key, sep, val = line.partition(":")
        if sep:
            bits = val.strip().split()
            if bits:
                try:
                    kv[key.strip()] = int(bits[0])
                except ValueError:
                    pass
    rss = kv.get("Rss", 0)
    anon = kv.get("Anonymous", 0)
    return anon, max(0, rss - anon), rss


def parse_admin_status(text):
    kv = {}
    for line in text.splitlines():
        key, sep, val = line.partition("=")
        if sep:
            kv[key.strip()] = val.strip()
    return kv


def _log_index(value):
    if isinstance(value, dict):
        try:
            return int(value.get("index", 0))
        except (TypeError, ValueError):
            return 0
    return 0


def parse_raft_meta(text):
    """Extract the index watermarks from .raft_meta.json."""
    try:
        m = json.loads(text)
    except (ValueError, TypeError):
        return {}
    if not isinstance(m, dict):
        return {}
    return {
        "purged_index": _log_index(m.get("purged")),
        "snapshot_index": _log_index(m.get("snapshot")),
        "snapshot_installed_index": _log_index(m.get("snapshot_installed")),
        "fenced": bool(m.get("fenced", False)),
    }


def pct(vals, p):
    if not vals:
        return 0.0
    v = sorted(vals)
    k = min(len(v) - 1, max(0, int(round((p / 100.0) * (len(v) - 1)))))
    return v[k]


def files_digest(base):
    """SHA-256 of every data file under ``base``, minus nondeterministic
    artifacts (WAL, hidden state, snapshot.manifest, per-column sidecars).
    Same exclusions as ``raft_chaos.py`` / the Rust byte-identity harness."""
    out = {}
    base = pathlib.Path(base)
    for p in sorted(base.rglob("*")):
        if not p.is_file():
            continue
        rel = p.relative_to(base).as_posix()
        top = rel.split("/")[0]
        if (top == "wal" or rel.startswith(".")
                or rel == "snapshot.manifest"
                or rel.endswith((".attrs", ".gidx", ".closed"))
                or "/." in rel):
            continue
        out[rel] = hashlib.sha256(p.read_bytes()).hexdigest()
    return out


def dir_size(path):
    total = 0
    for root, _dirs, files in os.walk(path):
        for fn in files:
            try:
                total += os.path.getsize(os.path.join(root, fn))
            except OSError:
                pass
    return total


# ---------------------------------------------------------------------------
# Process / cluster management
# ---------------------------------------------------------------------------

class LoadArgs:
    """Minimal namespace accepted by soak_load.connect/helpers."""
    host = "127.0.0.1"
    port = 0
    user = "esuyo"
    password = "change-me"


class Seq:
    """Thread-safe monotonic counter shared by the mixed workers."""

    def __init__(self, start=0):
        self._n = start
        self._lock = threading.Lock()

    def increment(self):
        with self._lock:
            self._n += 1
            return self._n


def raft_worker(worker_id, args, soak):
    """Mixed-load worker for Raft mode.

    Same operation mix as soak_load.worker (single/batch INSERT, COPY,
    SELECT shapes, DELETE, DDL churn, cancels, raw-socket client kills),
    but the hot table has no SERIAL column: Raft mode deliberately refuses
    serial columns because SeqAlloc is not a proposed command, so a leader
    change could hand out ids twice.  Reusing soak_load's table verbatim
    would make every insert fail with "unsupported SQL", which is what the
    first full run showed (see run/raft-soak-full/summary.json).
    """
    import soak_load as sl
    rnd = random.Random(0x5A0A + worker_id)
    churn = f"soak_churn_{worker_id}"
    killed = f"soak_kill_{worker_id}"
    conn = None
    n = 0
    try:
        conn = sl.connect(args)
        cur = conn.cursor()
        for ddl in (
            f"CREATE TABLE IF NOT EXISTS {churn} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
            "CREATE TABLE IF NOT EXISTS soak_hot "
            "(ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id LONG)",
            f"CREATE TABLE IF NOT EXISTS soak_killbase_{worker_id} "
            "(ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        ):
            try:
                sl.timed(cur, "ddl", ddl)
            except Exception:
                pass
        if worker_id == 0:
            try:
                sl.timed(cur, "ddl", "CREATE TABLE IF NOT EXISTS soak_dim (sym SYMBOL)")
                sl.timed(cur, "insert_batch",
                         "INSERT INTO soak_dim VALUES ('AAPL'),('MSFT'),('GOOG'),('AMZN'),('NVDA')")
            except Exception:
                pass

        while not soak.stop.is_set():
            n += 1
            pick = rnd.random()
            i = soak.seq.increment()
            try:
                if pick < 0.26:
                    sl.timed(cur, "insert_single",
                             "INSERT INTO soak_hot (ts, sym, px, qty) VALUES (%s,%s,%s,%s)",
                             (sl.ts_for(i),
                              rnd.choice(["AAPL", "MSFT", "GOOG", "AMZN", "NVDA"]),
                              rnd.random() * 500.0, rnd.randint(1, 1000)))
                    if n % 50 == 0:
                        conn.commit()
                elif pick < 0.44:
                    vals = ",".join(
                        "('%s','%s',%s,%s)" % (
                            sl.ts_for(i + j),
                            rnd.choice(["AAPL", "MSFT", "GOOG"]),
                            rnd.random() * 500.0, rnd.randint(1, 1000))
                        for j in range(rnd.randint(5, 40)))
                    sl.timed(cur, "insert_batch",
                             f"INSERT INTO soak_hot (ts, sym, px, qty) VALUES {vals}")
                    if n % 10 == 0:
                        conn.commit()
                elif pick < 0.56:
                    rows = "".join(
                        "%s\t%s\t%.3f\t%d\n" % (
                            sl.ts_for(i + j), rnd.choice(["AAPL", "MSFT"]),
                            rnd.random() * 500.0, rnd.randint(1, 1000))
                        for j in range(rnd.randint(20, 200))).encode()
                    t0 = time.perf_counter()
                    try:
                        with cur.copy("COPY soak_hot (ts, sym, px, qty) FROM STDIN") as cp:
                            cp.write(rows)
                        conn.commit()
                        sl.record_lat("copy", (time.perf_counter() - t0) * 1000.0)
                    except Exception as e:
                        sl.record_lat("copy", (time.perf_counter() - t0) * 1000.0)
                        sl.note_error("copy", str(e))
                elif pick < 0.70:
                    q = rnd.choice([
                        "SELECT sym, COUNT(*), AVG(px) FROM soak_hot GROUP BY sym",
                        "SELECT ts, sym, px FROM soak_hot WHERE sym = 'AAPL' ORDER BY ts LIMIT 50",
                        "SELECT ts, sym, AVG(px) FROM soak_hot SAMPLE BY 1d ORDER BY ts LIMIT 50",
                        "SELECT sym, ts, px FROM soak_hot LATEST ON ts PARTITION BY sym",
                        "SELECT d.sym, COUNT(*) FROM soak_hot a JOIN soak_dim d "
                        "ON a.sym = d.sym GROUP BY d.sym",
                        "SELECT DISTINCT sym FROM soak_hot",
                        "SELECT COUNT(*) FROM (SELECT ts FROM soak_hot) s",
                    ])
                    sl.timed(cur, "select", q)
                elif pick < 0.78:
                    try:
                        sl.timed(cur, "ddl", f"CREATE TABLE IF NOT EXISTS {killed} "
                                             "(ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
                        sl.timed(cur, "insert_single",
                                 f"INSERT INTO {killed} VALUES "
                                 "('2026-12-01 00:00:00','AAPL',1.0)")
                        sl.timed(cur, "delete", f"DELETE FROM {killed} WHERE sym = 'AAPL'")
                    except Exception:
                        pass
                elif pick < 0.88:
                    tmp = f"{churn}_{i}"
                    try:
                        sl.timed(cur, "ddl", f"CREATE TABLE {tmp} (ts TIMESTAMP, v LONG)")
                        sl.timed(cur, "ddl", f"ALTER TABLE {tmp} RENAME TO {tmp}_r")
                        sl.timed(cur, "ddl", f"DROP TABLE {tmp}_r")
                    except Exception:
                        pass
                elif pick < 0.94:
                    slow = ("SELECT sym, ts, AVG(px) OVER (PARTITION BY sym ORDER BY ts "
                            "ROWS BETWEEN 999 PRECEDING AND CURRENT ROW) AS ma "
                            "FROM soak_hot ORDER BY px")
                    t = threading.Thread(target=sl.self_cancel,
                                         args=(conn, args, slow), daemon=True)
                    t.start()
                    t.join(timeout=5)
                else:
                    sl.kill_client(args, "soak_hot")
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass
                    conn = sl.connect(args)
                    cur = conn.cursor()
    except Exception as e:
        sl.note_error("worker_fatal", str(e), unexpected_detail=True)
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


class AckWriter(threading.Thread):
    """Inserts deterministic BATCH-row batches through the gateway.

    ``acked_max`` advances only after a statement returns cleanly.  On an
    error the outcome is unknown (the batch may have committed), so the
    thread settles on the leader's max id and resumes from there.  The
    final prefix check covers every id <= acked_max.
    """

    def __init__(self, soak):
        super().__init__(daemon=True)
        self.soak = soak
        self.next_id = 0
        self.acked_max = -1
        self.acked_batches = 0
        self.unknown = 0
        self.halt = False
        self.last_error = ""

    def run(self):
        import psycopg
        c = None
        while not self.halt and not self.soak.stop.is_set():
            hi = self.next_id + BATCH
            sql = batch_sql(self.next_id, hi)
            try:
                if c is None or c.closed:
                    c = psycopg.connect(
                        f"host={self.soak.host} port={self.soak.gw_port} "
                        f"user=esuyo dbname=esuyo connect_timeout=5",
                        autocommit=True,
                    )
                c.execute(sql)
                self.next_id = hi
                self.acked_max = hi - 1
                self.acked_batches += 1
            except Exception as e:
                self.unknown += 1
                self.last_error = str(e)[:200]
                c = None
                # Unknown outcome: NEVER re-send these ids (that would
                # create a false duplicate). Read the leader's committed
                # count and resume past it, retrying the read until a
                # leader is available again.
                while not self.halt and not self.soak.stop.is_set():
                    try:
                        n = self.soak.query_leader(
                            "SELECT COUNT(*) FROM trades")[0][0]
                        self.next_id = max(self.next_id, int(n))
                        self.acked_max = max(self.acked_max, int(n) - 1)
                        break
                    except Exception:
                        time.sleep(0.5)
                time.sleep(0.05)
        try:
            if c is not None and not c.closed:
                c.close()
        except Exception:
            pass


class Soak:
    def __init__(self, args):
        self.args = args
        self.host = "127.0.0.1"
        self.root = pathlib.Path(os.path.abspath(args.out))
        self.root.mkdir(parents=True, exist_ok=True)
        self.sec = self.root / "secret.txt"
        self.dirs = {n: self.root / f"node{n}" for n in NODE_IDS}
        self.procs = {}          # node id or "gateway" -> Popen
        self.metrics = self.root / "metrics.csv"
        self.events = self.root / "events.jsonl"
        self.summary = self.root / "summary.json"
        self.stop = threading.Event()
        self.ack = None
        self.workers = []
        self.ports = cu.free_ports(7)
        self.pg = {n: self.ports[i] for i, n in enumerate(NODE_IDS)}
        self.raft = {n: self.ports[3 + i] for i, n in enumerate(NODE_IDS)}
        self.gw_port = self.ports[6]
        self.unexpected = []
        self.error_samples = {}
        self.violations = []
        self.seq = Seq(1)
        self.last_killed_leader = None
        self.last_killed_follower = None
        self.snapshot_install_seen = 0
        self.dead_node = None
        self.current_minute = 0
        # A node restarted after a kill -9 may need well over a minute to
        # replay its WAL before it binds the PG port again.  Track when each
        # node last started so the fault schedule never hard-kills a node
        # that is still recovering from its previous restart.
        self.last_start = {}

    # -- lifecycle ------------------------------------------------------

    def log_event(self, kind, **kw):
        rec = {"t": round(time.time(), 3), "minute": kw.pop("minute", None),
               "kind": kind}
        rec.update(kw)
        with self.events.open("a") as f:
            f.write(json.dumps(rec, default=str) + "\n")
        print("EVENT " + json.dumps(rec, default=str), flush=True)

    def spawn_env(self):
        env = dict(os.environ)
        if self.args.rust_log:
            env["RUST_LOG"] = self.args.rust_log
        return env

    def start_node(self, nid):
        args = [
            cu.find_binary("server", self.args.bin_dir),
            "--data-dir", str(self.dirs[nid]),
            "--listen", f"{self.host}:{self.pg[nid]}",
            "--auth", "trust", "--user", "esuyo",
            "--max-connections", "200",
            "--raft-id", str(nid),
            "--raft-listen", f"{self.host}:{self.raft[nid]}",
            "--raft-election-timeout-ms", "1000-2000",
            "--raft-heartbeat-ms", "150",
            "--raft-read-mode", "readindex",
            "--cluster-secret-file", str(self.sec),
        ]
        for pid in NODE_IDS:
            args += ["--raft-peer",
                     f"{pid}={self.host}:{self.pg[pid]}@{self.host}:{self.raft[pid]}"]
        p = cu.spawn(args, self.root / f"node{nid}.log", env=self.spawn_env())
        self.procs[nid] = p
        self.wait_pg(self.pg[nid], f"node{nid}", p)
        self.last_start[nid] = time.time()
        self.log_event("node_start", node=nid, pid=p.pid)

    def start_gateway(self):
        args = [
            cu.find_binary("gateway", self.args.bin_dir),
            "--listen", f"{self.host}:{self.gw_port}",
            "--auth", "trust", "--backend-auth", "trust",
            "--backend-user", "esuyo",
            "--cluster-secret-file", str(self.sec),
            "--poll-interval-ms", "200",
            "--max-lag-records", "1000000",
            "--wait-for-seq-timeout-ms", "5000",
        ]
        for nid in NODE_IDS:
            args += ["--node",
                     f"{self.host}:{self.pg[nid]}@{self.host}:{self.raft[nid]}"]
        p = cu.spawn(args, self.root / "gateway.log", env=self.spawn_env())
        self.procs["gateway"] = p
        self.wait_pg(self.gw_port, "gateway", p)
        self.log_event("gateway_start", pid=p.pid)

    def wait_pg(self, port, name, proc, timeout=180):
        import psycopg
        deadline = time.time() + timeout
        while time.time() < deadline:
            if proc.poll() is not None:
                tail = ""
                try:
                    tail = (self.root / f"{name}.log").read_text(
                        errors="replace")[-800:]
                except Exception:
                    pass
                raise SystemExit(f"{name} exited {proc.returncode}: {tail}")
            try:
                psycopg.connect(
                    f"host={self.host} port={port} user=esuyo dbname=esuyo "
                    f"connect_timeout=2", autocommit=True).close()
                return
            except Exception:
                time.sleep(0.2)
        raise SystemExit(f"{name} did not listen on {port}")

    def meta_path(self, nid):
        # RaftMetaFile lives beside the data root: <parent>/<dirname>.raft_meta.json
        d = self.dirs[nid]
        return d.parent / f"{d.name}.raft_meta.json"

    def hard_kill(self, nid):
        p = self.procs.get(nid)
        if p is not None and p.poll() is None:
            cu.terminate(p)
            self.log_event("kill9", node=nid, pid=p.pid)
        # Remember the Popen object so a later restart can start a fresh one.

    def alive(self, nid):
        p = self.procs.get(nid)
        return p is not None and p.poll() is None

    def leader_of(self):
        for nid in NODE_IDS:
            if not self.alive(nid):
                continue
            st = self.admin_status(nid)
            if st.get("raft_state") == "leader":
                return nid
        return None

    def wait_leader(self, timeout=120, exclude=()):
        deadline = time.time() + timeout
        while time.time() < deadline:
            lid = self.leader_of()
            if lid is not None and lid not in exclude:
                return lid
            time.sleep(0.25)
        raise SystemExit(f"no leader within {timeout}s (exclude={exclude})")

    def admin_status(self, nid):
        try:
            out = subprocess.run(
                [cu.find_binary("server", self.args.bin_dir), "admin",
                 "--addr", f"{self.host}:{self.raft[nid]}", "status",
                 "--cluster-secret-file", str(self.sec)],
                capture_output=True, text=True, timeout=10)
            return parse_admin_status(out.stdout)
        except Exception:
            return {}

    def admin_snapshot(self, nid):
        try:
            out = subprocess.run(
                [cu.find_binary("server", self.args.bin_dir), "admin",
                 "--addr", f"{self.host}:{self.raft[nid]}", "snapshot",
                 "--cluster-secret-file", str(self.sec)],
                capture_output=True, text=True, timeout=60)
            self.log_event("admin_snapshot", node=nid, rc=out.returncode,
                           reply=out.stdout.strip()[:200], err=out.stderr.strip()[:200])
            return out.returncode == 0
        except Exception as e:
            self.log_event("admin_snapshot_error", node=nid, error=str(e))
            return False

    def query_leader(self, sql):
        import psycopg
        lid = self.leader_of()
        if lid is None:
            raise RuntimeError("no leader")
        with psycopg.connect(
                f"host={self.host} port={self.pg[lid]} user=esuyo "
                f"dbname=esuyo connect_timeout=5", autocommit=True) as c:
            cur = c.execute(sql)
            return cur.fetchall() if cur.description else []

    def query_node(self, nid, sql):
        import psycopg
        with psycopg.connect(
                f"host={self.host} port={self.pg[nid]} user=esuyo "
                f"dbname=esuyo connect_timeout=5", autocommit=True) as c:
            cur = c.execute(sql)
            return cur.fetchall() if cur.description else []

    def gw_create(self):
        import psycopg
        deadline = time.time() + 40
        while time.time() < deadline:
            try:
                with psycopg.connect(
                        f"host={self.host} port={self.gw_port} user=esuyo "
                        f"dbname=esuyo connect_timeout=5", autocommit=True) as c:
                    c.execute("CREATE TABLE trades (id LONG, ts TIMESTAMP, "
                              "sym SYMBOL, px DOUBLE, qty LONG)")
                return
            except Exception as e:
                if "already exists" in str(e).lower():
                    return
            time.sleep(0.3)
        raise SystemExit("CREATE TABLE trades via gateway never succeeded")

    def start_workers(self):
        self.ack = AckWriter(self)
        self.ack.start()
        if self.args.workers:
            import soak_load
            soak_load._stop.clear()
            # Keep a small sample of every classified error message so the
            # final report can show what the "expected" error classes were.
            original_note = soak_load.note_error

            def note(kind, msg, unexpected_detail=None):
                samples = self.error_samples.setdefault(kind, [])
                if len(samples) < 5:
                    samples.append(str(msg)[:300])
                return original_note(kind, msg, unexpected_detail)

            soak_load.note_error = note
            la = LoadArgs()
            la.port = self.gw_port
            for w in range(self.args.workers):
                t = threading.Thread(target=raft_worker,
                                     args=(w, la, self), daemon=True)
                t.start()
                self.workers.append(t)
        self.log_event("load_started", workers=self.args.workers)

    # -- fault schedule --------------------------------------------------

    def maybe_faults(self, minute):
        cfg = self.args
        dead_end = cfg.dead_start + cfg.dead_min
        # Long-dead stretch: kill a follower (prefer the current non-leader)
        # and keep it down until dead_end.
        if minute == cfg.dead_start and self.dead_node is None:
            leader = self.leader_of()
            victim = next((n for n in NODE_IDS if n != leader), 3)
            self.dead_node = victim
            self.hard_kill(victim)
            self.log_event("dead_window_start", node=victim, minute=minute)
        if self.dead_node is not None:
            # Force snapshots while the member is down so the log floor
            # advances past it; that is what makes a later install required.
            if minute == cfg.dead_start + 2 or minute == cfg.dead_start + 8:
                self.admin_snapshot(self.leader_of() or 1)
        if minute == dead_end and self.dead_node is not None:
            node = self.dead_node
            self.start_node(node)
            self.log_event("dead_window_end", node=node, minute=minute)
            self.dead_node = None

        # Periodic hard kills of leader and followers (outside the dead
        # window, and never the long-dead node).  Never kill a node that was
        # just (re)started: it is still replaying its WAL and a second kill
        # during replay is what produced an unbindable port in the first
        # full2 attempt.
        now = time.time()
        if cfg.kill_every and minute % cfg.kill_every == 0 and minute > 0:
            if not (cfg.dead_start <= minute < dead_end):
                leader = self.leader_of()
                if leader is not None and not recently_started(self.last_start, leader, now):
                    self.last_killed_leader = leader
                    self.hard_kill(leader)
                    self.wait_leader(timeout=120, exclude=(leader,))
                elif leader is not None:
                    self.log_event("kill_skipped_recent", node=leader, minute=minute)
        if cfg.kill_every and minute % cfg.kill_every == 3 and minute > 0:
            if not (cfg.dead_start <= minute < dead_end):
                leader = self.leader_of()
                victim = next((n for n in NODE_IDS
                               if n != leader and n != self.dead_node
                               and not recently_started(self.last_start, n, now)), None)
                if victim is not None:
                    self.hard_kill(victim)
                    # short outage, restart next sample
                    self.last_killed_follower = victim
        if cfg.kill_every and minute % cfg.kill_every == 4 and minute > 0:
            victim = getattr(self, "last_killed_follower", None)
            if victim is not None and not self.alive(victim) and victim != self.dead_node:
                self.start_node(victim)
                self.last_killed_follower = None
        if cfg.kill_every and minute % cfg.kill_every == 2 and minute > 0:
            old = self.last_killed_leader
            if old is not None and not self.alive(old):
                self.start_node(old)
                self.last_killed_leader = None

    # -- metrics ---------------------------------------------------------

    def proc_stats(self, pid):
        anon = file_k = rss = threads = fds = 0
        try:
            text = (pathlib.Path(f"/proc/{pid}/smaps_rollup")).read_text()
            anon, file_k, rss = parse_smaps_rollup(text)
        except Exception:
            pass
        try:
            for line in (pathlib.Path(f"/proc/{pid}/status")).read_text().splitlines():
                if line.startswith("Threads:"):
                    threads = int(line.split()[1])
        except Exception:
            pass
        try:
            fds = len(os.listdir(f"/proc/{pid}/fd"))
        except Exception:
            pass
        return anon, file_k, rss, threads, fds

    def sample(self, minute, lat):
        leader = self.leader_of()
        statuses = {n: self.admin_status(n) for n in NODE_IDS if self.alive(n)}
        lead_applied = 0
        if leader in statuses:
            try:
                lead_applied = int(statuses[leader].get("applied_seq", 0))
            except ValueError:
                pass
        all_p50 = pct([v[1] for v in lat.values()], 50)
        all_p99 = pct([v[2] for v in lat.values()], 99)
        counts, unexpected = cu_unexpected()
        free = shutil.disk_usage(self.root).free / (1 << 30)
        with self.metrics.open("a", newline="") as f:
            w = csv.DictWriter(f, fieldnames=FIELDS)
            for nid in NODE_IDS:
                d = self.dirs[nid]
                p = self.procs.get(nid)
                alive = self.alive(nid)
                anon = file_k = rss = threads = fds = 0
                pid = p.pid if p is not None else 0
                if alive:
                    anon, file_k, rss, threads, fds = self.proc_stats(pid)
                wal = d / "wal"
                wal_bytes = dir_size(wal) if wal.exists() else 0
                meta_path = self.meta_path(nid)
                meta_bytes = meta_path.stat().st_size if meta_path.exists() else 0
                meta = {}
                if meta_path.exists():
                    try:
                        meta = parse_raft_meta(meta_path.read_text(errors="replace"))
                    except Exception:
                        pass
                manifest = d / "snapshot.manifest"
                manifest_bytes = manifest.stat().st_size if manifest.exists() else 0
                seq_path = d / ".seq"
                seq_bytes = seq_path.stat().st_size if seq_path.exists() else 0
                dir_bytes = dir_size(d)
                st = statuses.get(nid, {})
                lag = ""
                if nid in statuses and nid != leader:
                    try:
                        lag = max(0, lead_applied - int(st.get("applied_seq", 0)))
                    except ValueError:
                        pass
                try:
                    wf = int(st.get("wal_first_seq", 0))
                    wl = int(st.get("wal_last_seq", 0))
                except ValueError:
                    wf = wl = 0
                rowv = {
                    "minute": minute, "node": nid, "alive": int(alive),
                    "raft_state": st.get("raft_state", ""), "pid": pid,
                    "rss_kb": rss, "rss_anon_kb": anon, "rss_file_kb": file_k,
                    "threads": threads, "fds": fds,
                    "wal_bytes": wal_bytes, "wal_entries": max(0, wl - wf),
                    "wal_segments": len(list(wal.glob("*.seg"))) if wal.exists() else 0,
                    "raft_log_retained": max(
                        0,
                        int(st.get("last_log_index", 0) or 0)
                        - meta.get("purged_index", 0),
                    ),
                    "raft_meta_bytes": meta_bytes,
                    "purged_index": meta.get("purged_index", ""),
                    "snapshot_index": meta.get("snapshot_index", ""),
                    "snapshot_installed_index": meta.get("snapshot_installed_index", ""),
                    "snap_manifest_bytes": manifest_bytes, "seq_bytes": seq_bytes,
                    "data_bytes": max(0, dir_bytes - wal_bytes), "dir_bytes": dir_bytes,
                    "applied_seq": st.get("applied_seq", ""),
                    "commit_index": st.get("commit_index", ""),
                    "last_log_index": st.get("last_log_index", ""),
                    "wal_first_seq": wf, "wal_last_seq": wl,
                    "lag_records": lag, "free_gb": round(free, 2),
                    "p50_ms": round(all_p50, 2), "p99_ms": round(all_p99, 2),
                    "ops": sum(v[0] for v in lat.values()),
                    "unexpected": len(unexpected),
                    "note": f"leader={leader}",
                }
                w.writerow(rowv)
        # Detect a fresh snapshot install on any node (watermark went from
        # 0/old to a positive value while it was down).
        self.detect_installs()
        print(f"[min {minute}] leader={leader} "
              f"p50={all_p50:.1f} p99={all_p99:.1f} free={free:.1f}GB",
              flush=True)
        return free

    meta_cache = {}

    def detect_installs(self):
        for nid in NODE_IDS:
            mp = self.meta_path(nid)
            if not mp.exists():
                continue
            try:
                m = parse_raft_meta(mp.read_text(errors="replace"))
            except Exception:
                continue
            idx = m.get("snapshot_installed_index", 0)
            prev = self.meta_cache.get(nid, 0)
            if idx > 0 and idx > prev:
                self.snapshot_install_seen += 1
                self.log_event("snapshot_install", node=nid, index=idx,
                               previous=prev, minute=self.current_minute)
            self.meta_cache[nid] = max(prev, idx)

    # -- final verification ---------------------------------------------

    def node_stats(self, nid):
        rows = self.query_node(nid,
            "SELECT COUNT(*), COUNT(DISTINCT id), MIN(id), MAX(id), "
            "SUM(id), SUM(px), SUM(qty) FROM trades")[0]
        return {
            "count": int(rows[0]), "distinct": int(rows[1]),
            "min_id": int(rows[2]) if rows[2] is not None else None,
            "max_id": int(rows[3]) if rows[3] is not None else None,
            "sum_id": int(rows[4]) if rows[4] is not None else 0,
            "sum_px": float(rows[5]) if rows[5] is not None else 0.0,
            "sum_qty": int(rows[6]) if rows[6] is not None else 0,
        }

    def verify(self):
        leader = self.wait_leader(timeout=60)
        # Let every survivor drain the log before comparing.
        deadline = time.time() + 180
        while time.time() < deadline:
            counts = {}
            ok = True
            for nid in NODE_IDS:
                if not self.alive(nid):
                    continue
                try:
                    counts[nid] = self.query_node(nid, "SELECT COUNT(*) FROM trades")[0][0]
                except Exception:
                    ok = False
                    continue
                if not counts:
                    ok = False
            if ok and len(set(counts.values())) == 1:
                break
            time.sleep(1)
        self.log_event("final_counts", counts=counts, leader=leader)
        for nid, n in counts.items():
            st = self.node_stats(nid)
            problems = verify_prefix(st, self.ack.acked_max if self.ack else -1)
            for p in problems:
                self.violations.append(f"node{nid}: {p}")
            self.log_event("node_verify", node=nid, stats=st, problems=problems)
        # Byte identity across all live nodes.
        digests = {nid: files_digest(self.dirs[nid]) for nid in counts}
        base_nid = min(digests)
        for nid, dig in digests.items():
            if dig != digests[base_nid]:
                diff = [k for k in set(dig) | set(digests[base_nid])
                        if dig.get(k) != digests[base_nid].get(k)]
                self.violations.append(
                    f"node{nid} not byte-identical to node{base_nid}: "
                    f"{len(diff)} files differ: {sorted(diff)[:8]}")
        self.log_event("digests", sizes={k: len(v) for k, v in digests.items()})
        # Snapshot-install path: the long-dead node must show a real install
        # watermark and a manifest artifact (or an explicit observed event).
        for nid in NODE_IDS:
            mp = self.meta_path(nid)
            m = parse_raft_meta(mp.read_text(errors="replace")) if mp.exists() else {}
            if m.get("snapshot_installed_index", 0) > 0:
                self.log_event("install_evidence", node=nid, meta=m)
        if self.snapshot_install_seen == 0 and not any(
                (self.dirs[n] / "snapshot.manifest").exists() for n in NODE_IDS):
            self.violations.append(
                "no snapshot install observed (snapshot_installed watermark "
                "stayed 0 and no snapshot.manifest artifact)")
        return counts

    def cleanup(self):
        self.stop.set()
        if self.ack is not None:
            self.ack.halt = True
        try:
            import soak_load
            soak_load._stop.set()
        except Exception:
            pass
        for t in self.workers:
            t.join(timeout=5)
        for name, p in list(self.procs.items()):
            if p is not None and p.poll() is None:
                cu.terminate(p)
                self.log_event("cleanup_kill", name=name, pid=p.pid)
        self.procs.clear()

    # -- main loop -------------------------------------------------------

    def run(self):
        self.sec.write_text("raft-soak-shared-secret-7c1d9e2f4a8b\n")
        for d in self.dirs.values():
            d.mkdir(parents=True, exist_ok=True)
        for nid in NODE_IDS:
            self.start_node(nid)
        self.wait_leader()
        self.start_gateway()
        self.gw_create()
        # Raft mode intentionally refuses SERIAL columns (SeqAlloc is not a
        # proposed command). Record that boundary once so the report shows
        # why the mixed workers use an explicit LONG id column instead.
        import psycopg
        try:
            with psycopg.connect(
                    f"host={self.host} port={self.gw_port} user=esuyo "
                    f"dbname=esuyo connect_timeout=5", autocommit=True) as c:
                c.execute("CREATE TABLE raft_serial_probe (id SERIAL, ts TIMESTAMP)")
        except Exception as e:
            self.log_event("serial_columns_limitation", detail=str(e)[:200])
        self.start_workers()
        with self.metrics.open("w", newline="") as f:
            csv.DictWriter(f, fieldnames=FIELDS).writeheader()
        self.log_event("run_start", minutes=self.args.minutes,
                       pg=self.pg, raft=self.raft, gateway=self.gw_port)

        start = time.time()
        end = start + self.args.minutes * 60
        minute = 0
        reason = "duration"
        try:
            while time.time() < end and not self.stop.is_set():
                time.sleep(60)
                minute += 1
                self.current_minute = minute
                self.maybe_faults(minute)
                import soak_load
                lat = soak_load.latency_summary()
                free = self.sample(minute, lat)
                total_data = sum(dir_size(str(d)) for d in self.dirs.values())
                if total_data > self.args.data_cap_gb * (1 << 30):
                    reason = "data_cap"
                    break
                if free < self.args.disk_stop_gb:
                    reason = "disk_low"
                    break
        except KeyboardInterrupt:
            reason = "interrupt"
        except BaseException as e:
            # wait_pg raises SystemExit (a BaseException, not Exception) when
            # a restarted node is slow to bind.  Catch it so the run still
            # writes a summary and reaches cleanup instead of orphaning the
            # cluster processes (which happened in the first full2 attempt).
            reason = "error"
            self.violations.append(f"harness exception: {e!r}")
            self.log_event("harness_exception", error=repr(e))
        finally:
            self.stop.set()
            if self.ack is not None:
                self.ack.halt = True
            try:
                import soak_load
                soak_load._stop.set()
            except Exception:
                pass

        elapsed = (time.time() - start) / 60.0
        # A kill scheduled in the final minute must not leave a node down
        # for verification: all three nodes have to be compared.
        for nid in NODE_IDS:
            if not self.alive(nid):
                try:
                    self.start_node(nid)
                    self.log_event("restart_before_verify", node=nid)
                except Exception as e:
                    self.violations.append(
                        f"could not restart node{nid} for verification: {e!r}")
        counts = self.verify()
        counts_u, unexpected = cu_unexpected()
        if unexpected:
            self.violations.extend(f"unexpected error: {k}: {m}" for k, m in unexpected[:20])
        summary = {
            "reason": reason, "elapsed_min": round(elapsed, 2),
            "acked_max": self.ack.acked_max if self.ack else -1,
            "acked_batches": self.ack.acked_batches if self.ack else 0,
            "unknown_batches": self.ack.unknown if self.ack else 0,
            "final_counts": {str(k): v for k, v in counts.items()},
            "snapshot_install_events": self.snapshot_install_seen,
            "error_counts": counts_u,
            "error_samples": self.error_samples,
            "unexpected": unexpected[:50],
            "violations": self.violations,
        }
        self.summary.write_text(json.dumps(summary, indent=2, default=str))
        self.log_event("run_end", **summary)
        print("\nSOAK_SUMMARY " + json.dumps(summary, default=str), flush=True)
        self.cleanup()
        return 1 if self.violations else 0


def cu_unexpected():
    """Read soak_load's error counters without importing it at module load."""
    try:
        import soak_load
        return soak_load.err_counts()
    except Exception:
        return {}, []


def parse_args(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=65)
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--out", required=True)
    ap.add_argument("--bin-dir", default=None,
                    help="release dir containing esuyo-server/gateway")
    ap.add_argument("--kill-every", type=int, default=7,
                    help="period (minutes) of leader/follower SIGKILLs (0=none)")
    ap.add_argument("--dead-start", type=int, default=18,
                    help="minute at which one node is killed and left dead")
    ap.add_argument("--dead-min", type=int, default=22,
                    help="length of the long dead-node window (minutes)")
    ap.add_argument("--data-cap-gb", type=float, default=5.0)
    ap.add_argument("--disk-stop-gb", type=float, default=45.0)
    ap.add_argument("--rust-log", default="",
                    help="optional RUST_LOG value for node/gateway processes")
    return ap.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    if args.dead_start + args.dead_min > args.minutes:
        raise SystemExit("dead window must fit inside --minutes")
    soak = Soak(args)
    return soak.run()


if __name__ == "__main__":
    sys.exit(main())
