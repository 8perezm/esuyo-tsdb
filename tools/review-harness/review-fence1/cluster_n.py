#!/usr/bin/env python3
"""N-node wipe-one / wipe-two safety case.

Usage: cluster_n.py <bin> <workdir> <nnodes> <nwiped> [rows] [observe] [base_port]
Writes `rows` individually-acked rows to an N-node joint cluster, kill -9s
all nodes, wipes `nwiped` followers' DATA DIR (meta survives -> fenced),
restarts survivors first then wiped nodes, and verifies that EVERY acked
id is present on EVERY node and a fresh write replicates. Exit 0 = safe.
"""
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
N = int(sys.argv[3])
WIPED = int(sys.argv[4])
ROWS = int(sys.argv[5]) if len(sys.argv) > 5 else 100
OBSERVE = int(sys.argv[6]) if len(sys.argv) > 6 else 60
BASE = int(sys.argv[7]) if len(sys.argv) > 7 else 24000
PIDS = {}


def pg(i):
    return BASE + 2 * (i - 1)


def raft(i):
    return BASE + 2 * (i - 1) + 1


def ndir(i):
    return os.path.join(ROOT, f"n{i}")


def start(i):
    args = [BIN, "--data-dir", ndir(i), "--listen", f"127.0.0.1:{pg(i)}",
            "--raft-id", str(i), "--repl-listen", f"127.0.0.1:{raft(i)}",
            "--auth", "trust", "--cluster-secret-file", os.path.join(ROOT, "secret")]
    for j in range(1, N + 1):
        args += ["--raft-peer", f"{j}=127.0.0.1:{pg(j)}@127.0.0.1:{raft(j)}"]
    p = subprocess.Popen(args, stdout=open(os.path.join(ROOT, f"n{i}.log"), "ab"),
                         stderr=subprocess.STDOUT, start_new_session=True)
    PIDS[i] = p


def kill(i, sig=signal.SIGKILL):
    p = PIDS.get(i)
    if p and p.poll() is None:
        try:
            os.killpg(os.getpgid(p.pid), sig)
            p.wait(timeout=10)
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


def conn(port):
    return psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                           connect_timeout=4)


def sql(port, q):
    with conn(port) as c:
        c.execute(q)
        c.commit()


def ids(port):
    try:
        with conn(port) as c:
            return sorted(r[0] for r in c.execute("SELECT n FROM t").fetchall())
    except Exception:
        return None


def main():
    shutil.rmtree(ROOT, ignore_errors=True)
    os.makedirs(ROOT)
    with open(os.path.join(ROOT, "secret"), "w") as f:
        f.write("rfence1-cluster-secret" * 3)
    try:
        for i in range(1, N + 1):
            start(i)
        for i in range(1, N + 1):
            assert wait_tcp(pg(i)), f"n{i} never listened"
        t0 = time.time()
        while time.time() - t0 < 60:
            try:
                sql(pg(1), "CREATE TABLE t (n LONG)")
                break
            except Exception:
                time.sleep(1)
        for v in range(ROWS):
            ok = False
            for i in range(1, N + 1):
                try:
                    sql(pg(i), f"INSERT INTO t VALUES ({v})")
                    ok = True
                    break
                except Exception:
                    pass
            assert ok, f"row {v} not acked"
        for i in range(1, N + 1):
            deadline = time.time() + 120
            while time.time() < deadline and ids(pg(i)) != list(range(ROWS)):
                time.sleep(1)
            assert ids(pg(i)) == list(range(ROWS)), f"n{i} initial catch-up"
        for i in range(1, N + 1):
            kill(i)
        time.sleep(2)
        victims = list(range(N - WIPED + 1, N + 1))  # last WIPED nodes
        for i in victims:
            shutil.rmtree(ndir(i))  # meta survives
        for i in range(1, N + 1):
            if i not in victims:
                start(i)
        time.sleep(3)
        for i in victims:
            start(i)
        deadline = time.time() + OBSERVE
        fresh_written = False
        healed = False
        while time.time() < deadline:
            # Try the fresh write every iteration, not only once all
            # nodes report the old prefix (a race made the earlier
            # oracle miss a write that had in fact replicated).
            if not fresh_written:
                try:
                    sql(pg(1), f"INSERT INTO t VALUES ({ROWS})")
                    fresh_written = True
                except Exception:
                    pass
            if fresh_written and all(ids(pg(i)) == list(range(ROWS + 1))
                                     for i in range(1, N + 1)):
                healed = True
                break
            time.sleep(2)
        final = [len(ids(pg(i)) or []) for i in range(1, N + 1)]
        lost = [v for v in range(ROWS) if any(
            (ids(pg(i)) or []) and v not in ids(pg(i)) for i in range(1, N + 1))]
        ok = healed and not lost
        print(f"RESULT N={N} wiped={victims} healed={healed} rows_per_node={final} "
              f"acked_ids_present={ROWS-len(lost)}/{ROWS} verdict={'SAFE' if ok else 'VIOLATION'}",
              flush=True)
        sys.exit(0 if ok else 1)
    except Exception as e:
        print(f"RESULT ERROR {type(e).__name__}:{e} verdict=VIOLATION", flush=True)
        sys.exit(1)
    finally:
        for i in range(1, N + 1):
            kill(i, signal.SIGTERM)


if __name__ == "__main__":
    main()
