#!/usr/bin/env python3
"""fence1 speed A/B: single-row INSERT, fixed count, 2-node Raft cluster.

Usage: speed_ab.py <fixed_bin> <main_bin> <workroot> [count]
7 alternations fixed/main (fixed first), plus one main/main control
pair at the end (main vs main2 = same binary). Each run: fresh
2-node joint cluster in /dev/shm workroot, CREATE TABLE, time
`count` single-row INSERTs (autocommit, psycopg) on the leader.
Load1 at run start is recorded; runs only start when load1 < 2
(waits up to 120 s, else records and proceeds flagged).

Ports 23620-23623. Only own processes killed (pgid).
"""
import os
import shutil
import signal
import socket
import subprocess
import sys
import time

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg  # noqa

FIXED, MAIN, ROOT = sys.argv[1], sys.argv[2], sys.argv[3]
COUNT = int(sys.argv[4]) if len(sys.argv) > 4 else 20000
PG1, R1, PG2, R2 = 23620, 23621, 23622, 23623


def load1():
    try:
        return float(open("/proc/loadavg").read().split()[0])
    except Exception:
        return -1.0


def wait_load_lt2(max_s=180):
    t0 = time.time()
    while time.time() - t0 < max_s:
        if load1() < 2.0:
            return load1(), True
        time.sleep(5)
    return load1(), False


def start(binpath, d, sub, pg, raft, peers):
    os.makedirs(d, exist_ok=True)
    args = [binpath, "--data-dir", d, "--listen", f"127.0.0.1:{pg}",
            "--raft-id", str(sub), "--repl-listen", f"127.0.0.1:{raft}",
            "--auth", "trust", "--cluster-secret-file",
            os.path.join(ROOT, "secret")]
    for pid, ppg, pr in peers:
        args += ["--raft-peer", f"{pid}=127.0.0.1:{ppg}@127.0.0.1:{pr}"]
    log = open(os.path.join(d + ".log"), "ab")
    return subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT,
                            start_new_session=True)


def wait_tcp(port, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=2):
                return True
        except Exception:
            time.sleep(0.5)
    return False


def conn(port):
    return psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                           connect_timeout=5, autocommit=True)


def killp(p):
    if p is None:
        return
    try:
        os.killpg(os.getpgid(p.pid), signal.SIGKILL)
    except Exception:
        pass
    try:
        p.wait(timeout=10)
    except Exception:
        pass


def one_run(label, binpath, idx):
    procs = []
    droot = os.path.join(ROOT, f"run-{idx}")
    shutil.rmtree(droot, ignore_errors=True)
    peers = [(1, PG1, R1), (2, PG2, R2)]
    try:
        l1, okload = wait_load_lt2()
        p1 = start(binpath, os.path.join(droot, "n1"), 1, PG1, R1, peers)
        procs.append(p1)
        p2 = start(binpath, os.path.join(droot, "n2"), 2, PG2, R2, peers)
        procs.append(p2)
        assert wait_tcp(PG1) and wait_tcp(PG2), "nodes never listened"
        leader = None
        t0 = time.time()
        while time.time() - t0 < 60 and leader is None:
            for pg in (PG1, PG2):
                try:
                    with conn(pg) as c:
                        c.execute("CREATE TABLE t (n LONG)")
                    leader = pg
                    break
                except Exception:
                    time.sleep(1)
        assert leader, "no leader for CREATE"
        with conn(leader) as c:
            t0 = time.time()
            for n in range(COUNT):
                c.execute(f"INSERT INTO t VALUES ({n})")
            secs = time.time() - t0
        rps = COUNT / secs
        print(f"RESULT label={label} bin={os.path.basename(os.path.dirname(binpath)) or binpath} "
              f"secs={secs:.3f} rows/s={rps:.1f} count={COUNT} load1={l1:.2f} "
              f"load_ok={okload} run={idx}", flush=True)
        return secs
    finally:
        for p in procs:
            killp(p)
        shutil.rmtree(droot, ignore_errors=True)


def main():
    os.makedirs(ROOT, exist_ok=True)
    with open(os.path.join(ROOT, "secret"), "w") as f:
        f.write("fence1-speed-secret" * 2)
    seq = []
    for i in range(7):
        seq.append((f"fixed-{i+1}", FIXED))
        seq.append((f"main-{i+1}", MAIN))
    seq.append(("ctl-main-a", MAIN))
    seq.append(("ctl-main-b", MAIN))
    for idx, (label, b) in enumerate(seq):
        one_run(label, b, idx)
    print("SPEED_DONE", flush=True)


if __name__ == "__main__":
    main()
