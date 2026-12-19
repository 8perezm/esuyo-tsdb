#!/usr/bin/env python3
"""Copy of scripts/review_perf8/timeout_rate_probe.py with two harness-only
changes for the fix-raft-fatal investigation:
- PORT_BASE may be in 20700..20749 (task port block) instead of 20050/20250.
- Node stdout/stderr goes to WORK/logs/node{i}.log, outside the data dirs
  WORK/node{i}, so data dirs can be inspected/deleted without losing logs.
Workload, workers and classification are unchanged.
"""
import io
import json
import os
import random
import signal
import socket
import subprocess
import sys
import threading
import time

BIN = os.environ.get("ESUYO_BIN", "")
WORK = sys.argv[1]
BASE = int(os.environ.get("PORT_BASE", "20950"))
assert (20950 <= BASE and BASE + 5 <= 20999), BASE
PG = [BASE, BASE + 1, BASE + 2]
RP = [BASE + 3, BASE + 4, BASE + 5]
SECONDS = float(os.environ.get("SECONDS", "20"))
NCOPY = int(os.environ.get("NCOPY", "100"))
NCONFLICT = int(os.environ.get("NCONFLICT", "450"))
REPORT_EVERY = float(os.environ.get("REPORT_EVERY", "0"))
PROCS = [None, None, None]

os.makedirs(WORK, exist_ok=True)
os.makedirs(os.path.join(WORK, "logs"), exist_ok=True)
SECRET = os.path.join(WORK, "secret.txt")
with open(SECRET, "wb") as f:
    f.write(b"fix-raft-fatal-secret\n")

try:
    import psycopg
except Exception as e:
    print(f"psycopg import failed: {e}")
    raise


def sqlstate(e):
    return getattr(e, "sqlstate", None) or "?????"


def conn(port):
    return psycopg.connect(
        f"host=127.0.0.1 port={port} user=esuyo dbname=postgres",
        autocommit=True, connect_timeout=15)


class C:
    def __init__(self, port):
        self.port = port
        self.c = conn(port)
        self.cur = self.c.cursor()

    def ex(self, q):
        try:
            self.cur.execute(q)
            return ("ok", None, self.cur.fetchall() if self.cur.description else self.cur.rowcount)
        except Exception as e:
            return ("err", sqlstate(e), str(e)[:240])

    def copy(self, table, text):
        try:
            bio = io.BytesIO(text.encode())
            with self.cur.copy(f"COPY {table} FROM STDIN WITH (FORMAT csv)") as cp:
                while True:
                    ch = bio.read(1 << 16)
                    if not ch:
                        break
                    cp.write(ch)
            return ("ok", None, None)
        except Exception as e:
            return ("err", sqlstate(e), str(e)[:240])

    def close(self):
        try:
            self.c.close()
        except Exception:
            pass


def start_node(i):
    args = [BIN, "--data-dir", os.path.join(WORK, f"node{i}"), "--auth", "trust",
            "--listen", f"127.0.0.1:{PG[i]}", "--raft-id", str(i + 1),
            "--raft-listen", f"127.0.0.1:{RP[i]}", "--cluster-secret-file", SECRET,
            "--raft-read-mode", "none"]
    for j in (0, 1, 2):
        args += ["--raft-peer", f"{j + 1}=127.0.0.1:{PG[j]}@127.0.0.1:{RP[j]}"]
    log = open(os.path.join(WORK, "logs", f"node{i}.log"), "ab")
    p = subprocess.Popen(args, stdout=log, stderr=log)
    log.close()
    PROCS[i] = p
    return p


def wait_tcp(port, timeout=90, proc=None):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"server exited rc={proc.returncode} port {port}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"port {port} not up")


def stop_all():
    for i in (0, 1, 2):
        p = PROCS[i]
        if p is not None and p.poll() is None:
            try:
                p.send_signal(signal.SIGTERM)
            except Exception:
                pass
    for i in (0, 1, 2):
        p = PROCS[i]
        if p is not None and p.poll() is None:
            try:
                p.wait(timeout=5)
            except Exception:
                try:
                    p.kill()
                except Exception:
                    pass


def find_leader(timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        for i in (0, 1, 2):
            cc = None
            try:
                cc = C(PG[i])
                st, ssx, msg = cc.ex("CREATE TABLE lp_probe (x LONG)")
                if st == "ok":
                    name = f"lp_drop_{os.getpid()}_{int(time.time()*1000)%100000}"
                    c2 = C(PG[i])
                    c2.ex(f"CREATE TABLE {name} (x LONG)")
                    c2.ex(f"DROP TABLE {name}")
                    c2.close()
                    cc.ex("DROP TABLE lp_probe")
                    return i
            except Exception:
                pass
            finally:
                if cc:
                    cc.close()
        time.sleep(0.25)
    raise RuntimeError("no leader")


STATS_LOCK = threading.Lock()
RESULTS = []


def record(kind, elapsed, st, ssx, msg, detail=""):
    with STATS_LOCK:
        RESULTS.append({
            "kind": kind, "elapsed": elapsed, "st": st, "ssx": ssx,
            "msg": str(msg) if msg else "", "detail": detail,
        })


def classify(kind, t0, st, ssx, msg, detail=""):
    elapsed = time.time() - t0
    record(kind, elapsed, st, ssx, msg, detail)
    if REPORT_EVERY and (st != "ok" and ssx != "23505"):
        print(f"  {kind} ERR {elapsed:.2f}s ss={ssx} {str(msg)[:150]} {detail}", flush=True)


def run_worker(kind, idx, port, deadline, setup):
    cc = None
    try:
        cc = C(port)
    except Exception as e:
        classify(kind, time.time(), "err", sqlstate(e), str(e), f"connect{idx}")
        return
    seq = 0
    try:
        while time.time() < deadline:
            seq += 1
            t0 = time.time()
            try:
                if kind == "copy1":
                    cc.c.autocommit = False
                    cc.c.cursor().execute("BEGIN")
                    base = (idx * 100000000) + seq * NCOPY
                    txt = "".join(f"{base + j},1\n" for j in range(NCOPY))
                    r = cc.copy("t1", txt)
                    if r[0] != "ok":
                        try:
                            cc.c.rollback()
                        except Exception:
                            pass
                        classify(kind, t0, "err", r[1], r[2], f"copy{seq}")
                        if r[1] == "25006":
                            time.sleep(0.05)
                        continue
                    try:
                        cc.c.commit()
                        classify(kind, t0, "ok", None, None, f"copy{seq}")
                    except Exception as e:
                        try:
                            cc.c.rollback()
                        except Exception:
                            pass
                        classify(kind, t0, "err", sqlstate(e), str(e), f"commit{seq}")
                elif kind == "copy2":
                    cc.c.autocommit = False
                    cc.c.cursor().execute("BEGIN")
                    base = (idx * 100000000) + seq * NCOPY + 10000000
                    txt = "".join(f"{base + j},1\n" for j in range(NCOPY))
                    r1 = cc.copy("t1", txt)
                    r2 = cc.copy("t2", txt) if r1[0] == "ok" else ("err", "skip", "skip")
                    if r1[0] != "ok" or r2[0] != "ok":
                        try:
                            cc.c.rollback()
                        except Exception:
                            pass
                        rr = r1 if r1[0] != "ok" else r2
                        classify(kind, t0, "err", rr[1], rr[2], f"copy{seq}")
                        continue
                    try:
                        cc.c.commit()
                        classify(kind, t0, "ok", None, None, f"commit2_{seq}")
                    except Exception as e:
                        try:
                            cc.c.rollback()
                        except Exception:
                            pass
                        classify(kind, t0, "err", sqlstate(e), str(e), f"commit2_{seq}")
                elif kind == "insert":
                    base = (idx * 100000000) + seq * 50
                    vals = ",".join(f"({base + j},1)" for j in range(50))
                    st, ssx, msg = cc.ex(f"INSERT INTO t1 VALUES {vals}")
                    if st == "ok":
                        classify(kind, t0, "ok", None, None, f"ins{seq}")
                    else:
                        classify(kind, t0, "err", ssx, msg, f"ins{seq}")
                elif kind == "ddl":
                    tn = f"d_{idx}_{seq}"
                    cc.c.autocommit = True
                    st, ssx, msg = cc.ex(f"CREATE TABLE {tn} (x LONG)")
                    if st == "ok":
                        st2, ssx2, msg2 = cc.ex(f"DROP TABLE {tn}")
                        if st2 == "ok":
                            classify(kind, t0, "ok", None, None, f"ddl{seq}")
                        else:
                            classify(kind, t0, "err", ssx2, msg2, f"ddl_drop{seq}")
                    else:
                        classify(kind, t0, "err", ssx, msg, f"ddl_create{seq}")
                elif kind == "index":
                    st, ssx, msg = cc.ex(f"CREATE INDEX ix_{idx}_{seq} ON t1 (a)")
                    if st == "ok":
                        st2, ssx2, msg2 = cc.ex(f"DROP INDEX ix_{idx}_{seq}")
                        if st2 == "ok":
                            classify(kind, t0, "ok", None, None, f"idx{seq}")
                        else:
                            classify(kind, t0, "err", ssx2, msg2, f"idx_drop{seq}")
                    else:
                        classify(kind, t0, "err", ssx, msg, f"idx_create{seq}")
            except Exception as e:
                classify(kind, t0, "err", sqlstate(e), str(e), f"exc{seq}")
                try:
                    if cc:
                        cc.close()
                except Exception:
                    pass
                try:
                    cc = C(port)
                except Exception:
                    pass
    finally:
        if cc:
            cc.close()


def main():
    if not BIN or not os.path.exists(BIN):
        print(f"missing binary: {BIN}")
        return 2
    random.seed()
    procs = [start_node(i) for i in (0, 1, 2)]
    leader = None
    try:
        for i in (0, 1, 2):
            wait_tcp(PG[i], 90, procs[i])
        leader = find_leader()
        port = PG[leader]
        cc = C(port)
        for tn in ("t1", "t2"):
            st, ssx, msg = cc.ex(f"CREATE TABLE {tn} (a LONG, v LONG)")
            if st != "ok":
                raise RuntimeError(f"create {tn}: {ssx} {msg}")
            for _ in range(10):
                st, ssx, msg = cc.ex(f"CREATE UNIQUE INDEX uq_{tn} ON {tn} (a)")
                if st == "ok" or ssx == "42P07" or "already exists" in str(msg):
                    break
                if ssx != "40001":
                    raise RuntimeError(f"index {tn}: {ssx} {msg}")
                time.sleep(0.5)
        base = 0
        st, ssx, msg = cc.ex("INSERT INTO t1 VALUES (-1, 0)")
        if st != "ok" and ssx != "23505":
            raise RuntimeError(f"seed: {ssx} {msg}")
        cc.close()
        workers = [
            ("copy1", 1, port), ("copy1", 2, port),
            ("copy2", 3, port),
            ("insert", 4, port), ("insert", 5, port),
            ("ddl", 6, port), ("index", 7, port),
        ]
        deadline = time.time() + SECONDS
        ths = []
        for kind, idx, p in workers:
            th = threading.Thread(target=run_worker, args=(kind, idx, p, deadline, True), daemon=True)
            th.start()
            ths.append((kind, idx, th))
        while time.time() < deadline:
            time.sleep(min(0.5, max(0.01, deadline - time.time())))
        join_deadline = time.time() + 20
        for _, _, th in ths:
            th.join(timeout=max(0.1, join_deadline - time.time()))
        stuck = [(k, i) for k, i, th in ths if th.is_alive()]
        with STATS_LOCK:
            res = list(RESULTS)
        by_kind = {}
        msgs = {}
        for r in res:
            d = by_kind.setdefault(r["kind"], {"ok": 0, "40001": 0, "other_err": 0, "max_ok_ms": 0.0})
            if r["st"] == "ok":
                d["ok"] += 1
                d["max_ok_ms"] = max(d["max_ok_ms"], r["elapsed"] * 1000)
            elif r["ssx"] == "40001":
                d["40001"] += 1
                m = r["msg"]
                key = "other40001"
                for pat in ("write timed out", "leader state machine lagging",
                            "not yet applied", "not proposed", "write confirmation timed out",
                            "state machine lagging", "raft fatal"):
                    if pat in m:
                        key = pat
                        break
                msgs[key] = msgs.get(key, 0) + 1
                msgs.setdefault("examples", []).append(m[:300])
            else:
                d["other_err"] += 1
                msgs[r["ssx"]] = msgs.get(r["ssx"], 0) + 1
                if "raft fatal" in r["msg"] or "failed-stop" in r["msg"]:
                    msgs.setdefault("fatal_examples", []).append(r["msg"][:300])
        summary = {
            "binary": BIN,
            "seconds": SECONDS,
            "leader": leader + 1,
            "by_kind": by_kind,
            "timeout_msgs": {k: v for k, v in msgs.items() if k not in ("examples", "fatal_examples")},
            "examples": msgs.get("examples", [])[:4],
            "fatal_examples": msgs.get("fatal_examples", [])[:4],
            "stuck_workers": stuck,
        }
        print("SUMMARY " + json.dumps(summary), flush=True)
    except Exception as e:
        print(f"PROBE_ERROR {type(e).__name__}: {e}", flush=True)
        return 1
    finally:
        stop_all()
    return 0


if __name__ == "__main__":
    sys.exit(main())
