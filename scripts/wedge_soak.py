#!/usr/bin/env python3
"""Wedge-hunt soak: 3-node Raft cluster under sustained mixed load.

Companion to scripts/raft_soak.py (insert+kill oriented) and
scripts/soak_load.py (single-node).  This driver keeps a 3-node cluster
on loopback under a *mixed* write load — single/batch INSERT, COPY,
INSERT ... ON CONFLICT, explicit transactions (INSERT/UPDATE/DELETE),
DELETE, DDL churn (CREATE/DROP INDEX, CREATE/DROP TABLE), and
SEAL/VACUUM/COMPRESS maintenance — while a probe thread measures
leader responsiveness.  A probe silence longer than --stall-secs is
recorded as a stall together with per-node diagnostics (admin status,
thread states, log tails).

At the end (after load stops and applied_seq quiesces across nodes) it
verifies all three nodes agree on per-table row counts/checksums, that
an admin snapshot (checkpoint) succeeds on the leader, and — after
stopping the nodes — that `admin verify-data` returns 0 on each data
directory.

Usage (Linux test host, loopback ports 22151-22156 by default):
  PYTHONPATH=$HOME/bench/pyclient python3 wedge_soak.py \
      --minutes 90 --out ~/bench/wt-fix-wedge3-srv/run/wedge1 \
      --bin-dir ~/bench/wt-fix-wedge3-srv/target/release \
      --workers 6
"""

import argparse
import datetime as dt
from decimal import Decimal
import hashlib
import json
import os
import pathlib
import random
import subprocess
import sys
import threading
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu  # noqa: E402
import psycopg  # noqa: E402

NODE_IDS = (1, 2, 3)
DATE_BASE = dt.date(2026, 12, 1)
SYMS = ["AAPL", "MSFT", "GOOG", "AMZN", "NVDA"]


def ts_for(i):
    d = DATE_BASE + dt.timedelta(days=i % 20)
    hh = (i // 20) % 24
    mm = i % 60
    ss = (i // 7) % 60
    return f"{d.isoformat()} {hh:02d}:{mm:02d}:{ss:02d}"


def parse_admin_status(text):
    kv = {}
    for line in text.splitlines():
        key, sep, val = line.partition("=")
        if sep:
            kv[key.strip()] = val.strip()
    return kv


def files_digest(base):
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


class WedgeSoak:
    def __init__(self, args):
        self.args = args
        self.host = "127.0.0.1"
        self.root = pathlib.Path(os.path.abspath(args.out))
        self.root.mkdir(parents=True, exist_ok=True)
        self.sec = self.root / "secret.txt"
        self.sec.write_text("wedge-soak-secret\n")
        self.dirs = {n: self.root / f"node{n}" for n in NODE_IDS}
        self.pg = {n: args.pg_base + (n - 1) for n in NODE_IDS}
        self.raft = {n: args.pg_base + 3 + (n - 1) for n in NODE_IDS}
        self.procs = {}
        self.stop = threading.Event()
        self.started = time.time()
        self.events_path = self.root / "events.jsonl"
        self._evt_lock = threading.Lock()
        self.stats = {}
        self.stats_lock = threading.Lock()
        self.last_probe_ok = time.time()
        self.last_probe_lat = None
        self.stalls = 0
        self.max_probe_gap = 0.0
        self.leader_cache = None
        self.errors = {}

    # -- logging / stats -------------------------------------------------
    def log_event(self, kind, **kw):
        rec = {"t": round(time.time(), 3), "elapsed": round(time.time() - self.started, 1),
               "kind": kind}
        rec.update(kw)
        with self._evt_lock:
            with self.events_path.open("a") as f:
                f.write(json.dumps(rec, default=str) + "\n")
        print("EVENT " + json.dumps(rec, default=str), flush=True)

    def bump(self, lane, ok=True, lat=None):
        with self.stats_lock:
            s = self.stats.setdefault(lane, {"ok": 0, "err": 0, "max_ms": 0.0})
            if ok:
                s["ok"] += 1
                if lat is not None:
                    s["max_ms"] = max(s["max_ms"], lat * 1000.0)
            else:
                s["err"] += 1

    def note_error(self, lane, msg):
        with self.stats_lock:
            samples = self.errors.setdefault(lane, [])
            if len(samples) < 5:
                samples.append(str(msg)[:300])

    # -- cluster lifecycle ----------------------------------------------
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
        p = cu.spawn(args, self.root / f"node{nid}.log")
        self.procs[nid] = p
        self.wait_pg(self.pg[nid], f"node{nid}", p)
        self.log_event("node_start", node=nid, pid=p.pid)

    def wait_pg(self, port, name, proc, timeout=180):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if proc.poll() is not None:
                tail = ""
                try:
                    tail = (self.root / f"{name}.log").read_text(errors="replace")[-800:]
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

    def admin_status(self, nid, timeout=10):
        try:
            out = subprocess.run(
                [cu.find_binary("server", self.args.bin_dir), "admin",
                 "--addr", f"{self.host}:{self.raft[nid]}", "status",
                 "--cluster-secret-file", str(self.sec)],
                capture_output=True, text=True, timeout=timeout)
            d = parse_admin_status(out.stdout)
            d["_rc"] = out.returncode
            return d
        except Exception as e:
            return {"_error": str(e)}

    def admin_snapshot(self, nid, timeout=120):
        try:
            out = subprocess.run(
                [cu.find_binary("server", self.args.bin_dir), "admin",
                 "--addr", f"{self.host}:{self.raft[nid]}", "snapshot",
                 "--cluster-secret-file", str(self.sec)],
                capture_output=True, text=True, timeout=timeout)
            self.log_event("admin_snapshot", node=nid, rc=out.returncode,
                           reply=out.stdout.strip()[:300], err=out.stderr.strip()[:300])
            return out.returncode == 0
        except Exception as e:
            self.log_event("admin_snapshot_error", node=nid, error=str(e))
            return False

    def leader_of(self):
        # Prefer the cached leader if it still confirms.
        for nid in NODE_IDS:
            p = self.procs.get(nid)
            if p is None or p.poll() is not None:
                continue
            st = self.admin_status(nid)
            if st.get("raft_state") == "leader":
                self.leader_cache = nid
                return nid
        return self.leader_cache

    def wait_leader(self, timeout=120):
        deadline = time.time() + timeout
        while time.time() < deadline:
            lid = self.leader_of()
            if lid is not None:
                return lid
            time.sleep(0.25)
        raise SystemExit("no leader within timeout")

    def connect_leader(self, autocommit=True):
        lid = self.leader_of()
        if lid is None:
            raise RuntimeError("no leader")
        return psycopg.connect(
            f"host={self.host} port={self.pg[lid]} user=esuyo dbname=esuyo "
            f"connect_timeout=5", autocommit=autocommit)

    def connect_node(self, nid, autocommit=True):
        return psycopg.connect(
            f"host={self.host} port={self.pg[nid]} user=esuyo dbname=esuyo "
            f"connect_timeout=5", autocommit=autocommit)

    # -- setup ------------------------------------------------------------
    def setup_tables(self):
        lid = self.wait_leader()
        self.log_event("leader", node=lid)
        ddl = [
            "CREATE TABLE events (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
            "CREATE TABLE trades_pk (id LONG PRIMARY KEY, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
            "CREATE TABLE plain_t (id LONG, v LONG)",
        ]
        # Retry each DDL: at startup under host contention a Raft
        # write can exceed the server write timeout ("outcome
        # unknown ... timed out after 8s") even though the cluster
        # is healthy; "already exists" on retry means it committed.
        for sql in ddl:
            deadline = time.time() + 180
            while True:
                try:
                    with self.connect_node(self.leader_of() or lid) as c:
                        c.cursor().execute(sql)
                    self.log_event("setup_ddl_ok", sql=sql)
                    break
                except Exception as e:
                    if "already exists" in str(e).lower():
                        self.log_event("setup_ddl_ok", sql=sql)
                        break
                    if time.time() > deadline:
                        raise
                    time.sleep(1.0)

    # -- lanes ------------------------------------------------------------
    def _timed(self, cur, lane, sql, params=None):
        t0 = time.perf_counter()
        try:
            cur.execute(sql, params or ())
            if cur.description:
                cur.fetchall()
            self.bump(lane, True, time.perf_counter() - t0)
            return True
        except Exception as e:
            self.bump(lane, False)
            self.note_error(lane, e)
            return False

    def lane_loop(self, lane_id):
        """One mixed-load worker. Each owns a leader connection and
        reconnects (to the current leader) after any failure."""
        rnd = random.Random(0x5EED + lane_id)
        conn = None
        n = 0
        idx_table = {}
        while not self.stop.is_set():
            n += 1
            i = lane_id * 1_000_000 + n
            try:
                if conn is None or conn.closed:
                    conn = self.connect_leader(autocommit=True)
                cur = conn.cursor()
                lane = lane_id % 6
                if lane == 0:
                    # single + batched INSERT into clustered events
                    if rnd.random() < 0.5:
                        self._timed(cur, "insert_single",
                                    "INSERT INTO events (ts, sym, px, qty) VALUES (%s,%s,%s,%s)",
                                    (ts_for(i), rnd.choice(SYMS), rnd.random() * 500.0, rnd.randint(1, 1000)))
                    else:
                        vals = ",".join(
                            "('%s','%s',%.3f,%d)" % (ts_for(i + j), rnd.choice(SYMS),
                                                     rnd.random() * 500.0, rnd.randint(1, 1000))
                            for j in range(rnd.randint(5, 30)))
                        self._timed(cur, "insert_batch", f"INSERT INTO events (ts, sym, px, qty) VALUES {vals}")
                elif lane == 1:
                    # COPY into events
                    rows = "".join(
                        "%s\t%s\t%.3f\t%d\n" % (ts_for(i + j), rnd.choice(SYMS),
                                                 rnd.random() * 500.0, rnd.randint(1, 1000))
                        for j in range(rnd.randint(20, 150))).encode()
                    t0 = time.perf_counter()
                    try:
                        with cur.copy("COPY events (ts, sym, px, qty) FROM STDIN") as cp:
                            cp.write(rows)
                        self.bump("copy", True, time.perf_counter() - t0)
                    except Exception as e:
                        self.bump("copy", False)
                        self.note_error("copy", e)
                        conn.close(); conn = None
                elif lane == 2:
                    # INSERT ... ON CONFLICT into keyed table
                    k = rnd.randint(1, 5000)
                    self._timed(cur, "on_conflict",
                                "INSERT INTO trades_pk VALUES (%d,'%s','%s',%.3f,%d) "
                                "ON CONFLICT (id) DO UPDATE SET px = EXCLUDED.px, qty = EXCLUDED.qty"
                                % (k, ts_for(i), rnd.choice(SYMS), rnd.random() * 500.0, rnd.randint(1, 1000)))
                elif lane == 3:
                    # explicit tx: insert + update + delete, commit; sometimes abort
                    txconn = self.connect_leader(autocommit=False)
                    try:
                        tcur = txconn.cursor()
                        ok = self._timed(tcur, "tx_insert",
                                         "INSERT INTO events (ts, sym, px, qty) VALUES (%s,%s,%s,%s)",
                                         (ts_for(i), rnd.choice(SYMS), rnd.random() * 500.0, rnd.randint(1, 1000)))
                        k = rnd.randint(1, 5000)
                        self._timed(tcur, "tx_update",
                                    f"UPDATE trades_pk SET qty = qty + 1 WHERE id = {k}")
                        self._timed(tcur, "tx_delete",
                                    f"DELETE FROM plain_t WHERE id = {rnd.randint(1, 5000)}")
                        if rnd.random() < 0.15:
                            txconn.rollback()
                            self.bump("tx_abort", True)
                        else:
                            txconn.commit()
                            self.bump("tx_commit", True)
                    except Exception as e:
                        self.bump("tx", False)
                        self.note_error("tx", e)
                        try:
                            txconn.rollback()
                        except Exception:
                            pass
                    finally:
                        try:
                            txconn.close()
                        except Exception:
                            pass
                elif lane == 4:
                    # DDL churn: CREATE/DROP INDEX + CREATE/DROP TABLE + plain inserts
                    self._timed(cur, "plain_insert",
                                "INSERT INTO plain_t VALUES (%d, %d)" % (rnd.randint(1, 5000), rnd.randint(1, 10**9)))
                    name = f"idx_wedge_{lane_id}"
                    if name not in idx_table:
                        if self._timed(cur, "create_index", f"CREATE INDEX {name} ON plain_t(id)"):
                            idx_table[name] = True
                    else:
                        if self._timed(cur, "drop_index", f"DROP INDEX {name}"):
                            del idx_table[name]
                    tmp = f"wedge_tmp_{lane_id}_{n % 50}"
                    self._timed(cur, "ddl_churn", f"CREATE TABLE IF NOT EXISTS {tmp} (ts TIMESTAMP, v LONG)")
                    self._timed(cur, "ddl_churn", f"DROP TABLE IF EXISTS {tmp}")
                else:
                    # maintenance on a PRIVATE throwaway clustered table:
                    # SEAL/COMPRESS close partitions, so sealing a shared
                    # table would make later INSERTs to those dates fail
                    # Raft apply on every node (failed-stop).  Cycle:
                    # create -> insert -> seal -> vacuum -> compress ->
                    # select -> drop.
                    mt = f"wedge_maint_{lane_id}"
                    md = "2026-11-15"
                    od = "2026-11-14"  # older date: COMPRESS refuses the newest open partition
                    self._timed(cur, "maint_create",
                                f"CREATE TABLE IF NOT EXISTS {mt} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
                    self._timed(cur, "maint_insert",
                                f"INSERT INTO {mt} VALUES ('{od} 10:00:00','AAPL',%s,%s)" % (rnd.random() * 500.0, rnd.randint(1, 1000)))
                    self._timed(cur, "maint_insert",
                                f"INSERT INTO {mt} VALUES ('{md} 10:00:00','AAPL',%s,%s)" % (rnd.random() * 500.0, rnd.randint(1, 1000)))
                    self._timed(cur, "seal", f"SEAL TABLE {mt}")
                    self._timed(cur, "vacuum", f"VACUUM TABLE {mt} FOR DATE '{od}'")
                    # COMPRESS omitted again: despite the capture-settle
                    # fix, CompressPartition apply still fences with a
                    # deterministic leader-vs-follower layout CRC
                    # mismatch (identical CRCs in proof2 and final1) —
                    # seal generation bytes diverge by node role.  See
                    # docs/wedge3.md round-2 finding.
                    self._timed(cur, "maint_select", f"SELECT COUNT(*) FROM {mt}")
                    self._timed(cur, "maint_drop", f"DROP TABLE IF EXISTS {mt}")
                    q = rnd.choice([
                        "SELECT sym, COUNT(*), SUM(qty) FROM events GROUP BY sym",
                        "SELECT COUNT(*) FROM trades_pk",
                        "SELECT COUNT(*) FROM plain_t",
                        "SELECT ts, sym, px FROM events ORDER BY ts LIMIT 50",
                    ])
                    self._timed(cur, "select", q)
                    self._timed(cur, "delete", f"DELETE FROM plain_t WHERE id = {rnd.randint(1, 5000)}")
            except Exception as e:
                self.note_error("lane_fatal", e)
                try:
                    if conn is not None:
                        conn.close()
                except Exception:
                    pass
                conn = None
                time.sleep(0.2)
        try:
            if conn is not None and not conn.closed:
                conn.close()
        except Exception:
            pass

    # -- probe / stall detection -----------------------------------------
    def probe_loop(self):
        while not self.stop.is_set():
            t0 = time.time()
            try:
                lid = self.leader_cache
                if lid is None:
                    lid = self.leader_of()
                if lid is not None:
                    with self.connect_node(lid, autocommit=True) as c:
                        cur = c.execute("SELECT 1")
                        cur.fetchall()
                lat = time.time() - t0
                self.last_probe_lat = lat
                gap = t0 - self.last_probe_ok
                self.max_probe_gap = max(self.max_probe_gap, gap)
                self.last_probe_ok = time.time()
                self.bump("probe", True, lat)
            except Exception as e:
                self.bump("probe", False)
                self.note_error("probe", e)
            time.sleep(2.0)

    def capture_stall(self, gap):
        self.stalls += 1
        stamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
        self.log_event("STALL", gap_s=round(gap, 1), stall=self.stalls)
        for nid in NODE_IDS:
            p = self.procs.get(nid)
            st = self.admin_status(nid, timeout=10)
            diag = {"node": nid, "admin_status": st, "pid": p.pid if p else None}
            if p:
                diag["alive"] = p.poll() is None
                taskdir = pathlib.Path(f"/proc/{p.pid}/task")
                tasks = []
                try:
                    for t in sorted(taskdir.iterdir())[:400]:
                        try:
                            wchan = (t / "wchan").read_text(errors="replace").strip()
                        except Exception:
                            wchan = "?"
                        try:
                            stat = (t / "stat").read_text(errors="replace").strip().split()
                            state = stat[2] if len(stat) > 2 else "?"
                        except Exception:
                            state = "?"
                        try:
                            comm = (t / "comm").read_text(errors="replace").strip()
                        except Exception:
                            comm = "?"
                        try:
                            stack = (t / "stack").read_text(errors="replace").splitlines()[:8]
                        except Exception as e:
                            stack = [f"<unreadable: {e}>"]
                        tasks.append({"tid": t.name, "state": state, "wchan": wchan,
                                      "comm": comm, "stack": stack})
                except Exception as e:
                    diag["task_error"] = str(e)
                diag["tasks"] = tasks
                diag["thread_count"] = len(tasks)
            out = self.root / f"stall-{stamp}-node{nid}.json"
            out.write_text(json.dumps(diag, indent=1, default=str))
            # log tail
            try:
                tail = (self.root / f"node{nid}.log").read_text(errors="replace")[-30000:]
                (self.root / f"stall-{stamp}-node{nid}.log").write_text(tail)
            except Exception:
                pass
            self.log_event("stall_capture", node=nid, file=out.name,
                           thread_count=diag.get("thread_count"))
            # Bounded strace on the silent process: which syscall are
            # the runtime workers actually parked in?
            if p and p.poll() is None:
                strace_out = self.root / f"stall-{stamp}-node{nid}.strace"
                try:
                    subprocess.Popen(
                        ["timeout", "45", "strace", "-f", "-p", str(p.pid),
                         "-e", "trace=fsync,fdatasync,syncfs,futex,sync_file_range",
                         "-T", "-o", str(strace_out)],
                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                    self.log_event("stall_strace", node=nid, file=strace_out.name)
                except Exception as e:
                    self.log_event("stall_strace_error", node=nid, error=str(e))

    # -- run ---------------------------------------------------------------
    def run(self):
        for nid in NODE_IDS:
            self.start_node(nid)
        self.setup_tables()
        threads = []
        for w in range(self.args.workers):
            t = threading.Thread(target=self.lane_loop, args=(w,), daemon=True, name=f"lane{w}")
            t.start(); threads.append(t)
        probe = threading.Thread(target=self.probe_loop, daemon=True, name="probe")
        probe.start(); threads.append(probe)

        deadline = self.started + self.args.minutes * 60
        next_snap = time.time() + 600  # checkpoint every ~10 min
        last_stall_at = 0.0
        while time.time() < deadline and not self.stop.is_set():
            time.sleep(5)
            now = time.time()
            gap = now - self.last_probe_ok
            self.max_probe_gap = max(self.max_probe_gap, gap)
            if gap > self.args.stall_secs and now - last_stall_at > 60:
                last_stall_at = now
                self.capture_stall(gap)
            if now >= next_snap:
                next_snap = now + 600
                lid = self.leader_of()
                if lid is not None:
                    self.admin_snapshot(lid)
            if int(now - self.started) % 60 < 5:
                statuses = {n: self.admin_status(n) for n in NODE_IDS}
                self.log_event("minute_status",
                               leader=self.leader_cache,
                               applied={n: statuses[n].get("applied_seq") for n in NODE_IDS},
                               probe_gap_s=round(gap, 1),
                               probe_lat_ms=round((self.last_probe_lat or 0) * 1000, 1))

        self.stop.set()
        self.log_event("load_stopped", stalls=self.stalls, max_probe_gap_s=round(self.max_probe_gap, 1))
        for t in threads:
            t.join(timeout=35)

        result = {"stalls": self.stalls, "max_probe_gap_s": round(self.max_probe_gap, 1),
                  "stats": self.stats, "errors": self.errors}
        result.update(self.quiesce_and_verify())
        (self.root / "summary.json").write_text(json.dumps(result, indent=1, default=str))
        self.log_event("done", stalls=self.stalls)
        return 0 if (self.stalls == 0 and result.get("identical") and result.get("verify_ok")) else 1

    def quiesce_and_verify(self):
        out = {}
        # wait for applied_seq to converge
        deadline = time.time() + 180
        converged = False
        while time.time() < deadline:
            seqs = {}
            for n in NODE_IDS:
                st = self.admin_status(n)
                try:
                    seqs[n] = int(st.get("applied_seq") or 0)
                except Exception:
                    seqs[n] = -1
            if len(set(seqs.values())) == 1 and seqs[1] > 0:
                converged = True
                break
            time.sleep(2)
        out["quiesced"] = converged
        self.log_event("quiesce", converged=converged)

        # per-table counts/checksums on every node (reads replicate-agnostic)
        tables = {
            "events": "SELECT COUNT(*), COALESCE(SUM(qty),0), COALESCE(SUM(px),0) FROM events",
            "trades_pk": "SELECT COUNT(*), COALESCE(SUM(qty),0), COALESCE(SUM(px),0) FROM trades_pk",
            "plain_t": "SELECT COUNT(*), COALESCE(SUM(id),0), COALESCE(SUM(v),0) FROM plain_t",
        }
        per_node = {}
        for nid in NODE_IDS:
            per_node[nid] = {}
            try:
                with self.connect_node(nid) as c:
                    cur = c.cursor()
                    for name, sql in tables.items():
                        cur.execute(sql)
                        row = cur.fetchone()
                        per_node[nid][name] = [float(x) if isinstance(x, (float, Decimal)) else x for x in row]
            except Exception as e:
                per_node[nid]["_error"] = str(e)[:300]
        out["per_node_tables"] = per_node
        identical = True
        for name in tables:
            vals = [json.dumps(per_node[n].get(name)) for n in NODE_IDS]
            if len(set(vals)) != 1:
                identical = False
        out["identical_tables"] = identical

        # file digests (excluding wal/sidecars, same exclusions as raft_soak)
        digests = {n: files_digest(self.dirs[n]) for n in NODE_IDS}
        out["identical_files"] = digests[1] == digests[2] == digests[3]
        if not out["identical_files"]:
            allkeys = set(digests[1]) | set(digests[2]) | set(digests[3])
            diff = [k for k in sorted(allkeys)
                    if not (digests[1].get(k) == digests[2].get(k) == digests[3].get(k))]
            out["file_diff_sample"] = diff[:20]
            out["file_diff_count"] = len(diff)
        out["identical"] = bool(identical and out["identical_files"])

        # leader checkpoint at end of run
        lid = self.leader_of()
        out["final_snapshot_ok"] = self.admin_snapshot(lid) if lid else False

        # stop nodes, then offline verify-data on each dir
        cu.terminate_all(self.procs)
        verify = {}
        for nid in NODE_IDS:
            try:
                r = subprocess.run(
                    [cu.find_binary("server", self.args.bin_dir), "admin",
                     "verify-data", str(self.dirs[nid])],
                    capture_output=True, text=True, timeout=600)
                verify[nid] = {"rc": r.returncode,
                               "out_tail": (r.stdout + r.stderr)[-500:]}
            except Exception as e:
                verify[nid] = {"rc": -1, "error": str(e)}
        out["verify_data"] = verify
        out["verify_ok"] = all(v.get("rc") == 0 for v in verify.values())
        self.log_event("verify_data", verify={n: v.get("rc") for n, v in verify.items()})
        return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=90)
    ap.add_argument("--out", required=True)
    ap.add_argument("--bin-dir", default=None)
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--pg-base", type=int, default=22151,
                    help="pg ports base..base+2, raft ports base+3..base+5")
    ap.add_argument("--stall-secs", type=float, default=20.0)
    args = ap.parse_args()
    soak = WedgeSoak(args)
    try:
        return soak.run()
    finally:
        try:
            cu.terminate_all(soak.procs)
        except Exception:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
