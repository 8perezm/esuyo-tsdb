#!/usr/bin/env python3
"""Robust 2-node wipe-meta-survives reproducer (independent negative control).

Usage: core_repro_rf.py <bin> <workdir> [rows] [observe_secs] [base_port]
Exit 0 = recovered (healed to all rows + a fresh write replicated),
      1 = stalled (the pristine-main bug) or harness error.

Differs from the author's small_repro.py: cleans the workdir at start and
retries CREATE TABLE/INSERT robustly (a transient election error must not
abort the run). Uses FENCE_PORT_BASE from argv (caller's port range).
"""
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

BIN, ROOT = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
ROWS = int(sys.argv[3]) if len(sys.argv) > 3 else 120
OBSERVE = int(sys.argv[4]) if len(sys.argv) > 4 else 60
BASE = int(sys.argv[5]) if len(sys.argv) > 5 else 24000
PIDS = {}


def pg(i):
    return BASE + 2 * (i - 1)


def raft(i):
    return BASE + 2 * (i - 1) + 1


def ndir(i):
    return os.path.join(ROOT, f"n{i}")


def meta(i):
    return os.path.join(ROOT, f"n{i}.raft_meta.json")


def start(i):
    args = [BIN, "--data-dir", ndir(i), "--listen", f"127.0.0.1:{pg(i)}",
            "--raft-id", str(i), "--repl-listen", f"127.0.0.1:{raft(i)}",
            "--auth", "trust", "--cluster-secret-file", os.path.join(ROOT, "secret"),
            "--raft-peer", f"1=127.0.0.1:{pg(1)}@127.0.0.1:{raft(1)}",
            "--raft-peer", f"2=127.0.0.1:{pg(2)}@127.0.0.1:{raft(2)}"]
    p = subprocess.Popen(args, stdout=open(os.path.join(ROOT, f"n{i}.log"), "ab"),
                         stderr=subprocess.STDOUT, start_new_session=True)
    PIDS[i] = p


def kill(i, sig=signal.SIGKILL):
    p = PIDS.get(i)
    if p and p.poll() is None:
        try:
            os.killpg(os.getpgid(p.pid), sig)
            p.wait(timeout=15)
        except Exception:
            pass
    PIDS.pop(i, None)


def wait_tcp(port, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=2):
                return True
        except Exception:
            time.sleep(0.4)
    return False


def sql(port, q):
    with psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                         connect_timeout=4) as c:
        c.execute(q)
        c.commit()


def count(port):
    try:
        with psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                             connect_timeout=4) as c:
            return c.execute("SELECT COUNT(*) FROM t").fetchone()[0]
    except Exception:
        return None


def wait_count(port, want, timeout=90):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if count(port) == want:
            return True
        time.sleep(1)
    return False


def metainfo(i):
    try:
        m = json.load(open(meta(i)))
        return (f"committed={(m.get('committed') or {}).get('index')} "
                f"fenced={m.get('fenced')} "
                f"point={(m.get('fenced_committed') or {}).get('index')} "
                f"vote={(m.get('vote') or {}).get('leader_id')}")
    except Exception as e:
        return f"metaerr:{e}"


def main():
    shutil.rmtree(ROOT, ignore_errors=True)
    os.makedirs(ROOT)
    with open(os.path.join(ROOT, "secret"), "w") as f:
        f.write("rfence1-core-secret" * 3)
    recovered = False
    try:
        for i in (1, 2):
            start(i)
        for i in (1, 2):
            assert wait_tcp(pg(i)), f"n{i} never listened"
        leader = None
        t0 = time.time()
        while time.time() - t0 < 60 and leader is None:
            for i in (1, 2):
                try:
                    sql(pg(i), "CREATE TABLE t (n LONG)")
                    leader = i
                    break
                except Exception:
                    time.sleep(1)
        assert leader, "no leader accepted CREATE"
        for v in range(ROWS):
            ok = False
            for i in (1, 2):
                try:
                    sql(pg(i), f"INSERT INTO t VALUES ({v})")
                    ok = True
                    break
                except Exception:
                    pass
            assert ok, f"row {v} never acked"
        for i in (1, 2):
            assert wait_count(pg(i), ROWS, 120), f"n{i} initial catch-up"
        print(f"INITIAL rows={ROWS} on both; pre-kill n2 {metainfo(2)}", flush=True)
        for i in (1, 2):
            kill(i, signal.SIGKILL)
        time.sleep(2)
        pre = json.load(open(meta(2)))
        assert (pre.get("committed") or {}).get("index", 0) > 0, "no committed point"
        shutil.rmtree(ndir(2))  # data wiped, sibling meta survives
        t0 = time.time()
        start(1)
        assert wait_tcp(pg(1))
        time.sleep(3)
        start(2)
        assert wait_tcp(pg(2))
        deadline = time.time() + OBSERVE
        while time.time() < deadline:
            if count(pg(2)) == ROWS:
                for lp in (pg(1),):
                    try:
                        sql(lp, f"INSERT INTO t VALUES ({ROWS + 777})")
                        if wait_count(pg(2), ROWS + 1, 20):
                            recovered = True
                            break
                    except Exception:
                        pass
            time.sleep(2)
        print(f"RESULT recovered={recovered} heal_s={time.time()-t0:.1f} "
              f"n1={count(pg(1))} n2={count(pg(2))} "
              f"post_n2={metainfo(2)}", flush=True)
        sys.exit(0 if recovered else 1)
    except Exception as e:
        print(f"RESULT ERROR {type(e).__name__}:{e} recovered=False", flush=True)
        sys.exit(1)
    finally:
        for i in (1, 2):
            kill(i, signal.SIGTERM)


if __name__ == "__main__":
    main()
