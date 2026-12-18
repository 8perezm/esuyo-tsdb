#!/usr/bin/env python3
"""Partition/heal probe on a 3-node fixed cluster (SIGSTOP, no sudo).

Freeze node3 (SIGSTOP) and kill the leader node1; verify NO write is
acked while only one voter is alive (no split brain / no lost commit),
then SIGCONT node3, wait for a new leader and verify every originally
acked id plus a fresh write on all three nodes.

Usage: partition_heal_rf.py <bin> <workdir> [rows] [base_port]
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
ROWS = int(sys.argv[3]) if len(sys.argv) > 3 else 60
BASE = int(sys.argv[4]) if len(sys.argv) > 4 else 24000
PIDS = {}


def pg(i):
    return BASE + 2 * (i - 1)


def start(i):
    args = [BIN, "--data-dir", os.path.join(ROOT, f"n{i}"), "--listen", f"127.0.0.1:{pg(i)}",
            "--raft-id", str(i), "--repl-listen", f"127.0.0.1:{pg(i)+1}", "--auth", "trust",
            "--cluster-secret-file", os.path.join(ROOT, "secret")]
    for j in (1, 2, 3):
        args += ["--raft-peer", f"{j}=127.0.0.1:{pg(j)}@127.0.0.1:{pg(j)+1}"]
    p = subprocess.Popen(args, stdout=open(os.path.join(ROOT, f"n{i}.log"), "ab"),
                         stderr=subprocess.STDOUT, start_new_session=True)
    PIDS[i] = p


def sig(i, s):
    p = PIDS.get(i)
    if p and p.poll() is None:
        try:
            os.killpg(os.getpgid(p.pid), s)
        except Exception:
            pass


def wait_tcp(port, timeout=30):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return True
        except Exception:
            time.sleep(0.3)
    return False


def conn(port):
    return psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                           connect_timeout=3)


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
    open(os.path.join(ROOT, "secret"), "w").write("rfence1-partition-secret" * 3)
    try:
        for i in (1, 2, 3):
            start(i)
        for i in (1, 2, 3):
            assert wait_tcp(pg(i)), f"n{i} never listened"
        t0 = time.time()
        while time.time() - t0 < 60:
            try:
                sql(pg(1), "CREATE TABLE t (n LONG)")
                for v in range(ROWS):
                    for i in (1, 2, 3):
                        try:
                            sql(pg(i), f"INSERT INTO t VALUES ({v})")
                            break
                        except Exception:
                            pass
                break
            except Exception:
                time.sleep(1)
        for i in (1, 2, 3):
            deadline = time.time() + 120
            while time.time() < deadline and ids(pg(i)) != list(range(ROWS)):
                time.sleep(1)
            assert ids(pg(i)) == list(range(ROWS)), f"n{i} initial catchup"
        # Partition: freeze node3, kill node1 (assume it was leader).
        sig(3, signal.SIGSTOP)
        sig(1, signal.SIGKILL)
        time.sleep(3)
        acked_during_partition = False
        for attempt in range(5):
            try:
                sql(pg(2), f"INSERT INTO t VALUES ({ROWS + 900 + attempt})")
                acked_during_partition = True
                break
            except Exception:
                time.sleep(1)
        # Heal: resume node3.
        sig(3, signal.SIGCONT)
        healed = False
        deadline = time.time() + 60
        while time.time() < deadline:
            if ids(pg(2)) == list(range(ROWS)) or ids(pg(3)) == list(range(ROWS)):
                try:
                    sql(pg(2), f"INSERT INTO t VALUES ({ROWS})")
                    if (ids(pg(2)) or []) == list(range(ROWS + 1)):
                        healed = True
                        break
                except Exception:
                    pass
            time.sleep(2)
        final = [len(ids(pg(i)) or []) for i in (1, 2, 3)]
        ok = (not acked_during_partition) and healed and final[1] == ROWS + 1 and final[2] == ROWS + 1
        print(f"RESULT acked_during_partition={acked_during_partition} healed_after_CONT={healed} "
              f"rows_n2_n3={final[1:]}/{ROWS+1} verdict={'SAFE' if ok else 'VIOLATION'}", flush=True)
        sys.exit(0 if ok else 1)
    except Exception as e:
        print(f"RESULT ERROR {type(e).__name__}:{e} verdict=VIOLATION", flush=True)
        sys.exit(1)
    finally:
        sig(3, signal.SIGCONT)
        for i in (1, 2, 3):
            sig(i, signal.SIGTERM)


if __name__ == "__main__":
    main()
