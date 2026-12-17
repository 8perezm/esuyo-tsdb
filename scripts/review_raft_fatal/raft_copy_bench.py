#!/usr/bin/env python3
"""3-node Raft leader COPY throughput timing for review/perf8.

Usage: raft_copy_bench.py <binary> <case> <tag>
Cases: copy1m (1M rows into plain table), copyuq (200k rows into UNIQUE table).
Loopback ports 20270-20275 only. Run under ~/bench/run/quiet on the laptop.
Prints one RESULT json line.
"""
import io
import json
import pathlib
import shutil
import signal
import socket
import subprocess
import sys
import time

import psycopg

BIN, CASE, TAG = sys.argv[1], sys.argv[2], sys.argv[3]
BASE = pathlib.Path(f"/dev/shm/review-raft-fatal-speed/raft-{TAG}")
shutil.rmtree(BASE, ignore_errors=True)
BASE.mkdir(parents=True)
PG = [20950, 20951, 20952]
RP = [20953, 20954, 20955]
SECRET = BASE / "secret.txt"
SECRET.write_bytes(b"review-perf8-raft-secret\n")
PROCS = [None, None, None]


def start_node(i):
    args = [BIN, "--data-dir", str(BASE / f"node{i}"), "--auth", "trust",
            "--listen", f"127.0.0.1:{PG[i]}", "--raft-id", str(i + 1),
            "--raft-listen", f"127.0.0.1:{RP[i]}", "--cluster-secret-file", str(SECRET),
            "--raft-read-mode", "none"]
    for j in (0, 1, 2):
        args += ["--raft-peer", f"{j + 1}=127.0.0.1:{PG[j]}@127.0.0.1:{RP[j]}"]
    log = open(BASE / f"node{i}.log", "ab")
    p = subprocess.Popen(args, stdout=log, stderr=log)
    log.close()
    PROCS[i] = p


def wait_tcp(port, timeout=90):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"port {port} not up")


def stop_all():
    for p in PROCS:
        if p is not None and p.poll() is None:
            try:
                p.send_signal(signal.SIGTERM)
            except Exception:
                pass
    for p in PROCS:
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
                cc = psycopg.connect(
                    f"host=127.0.0.1 port={PG[i]} user=esuyo dbname=postgres",
                    autocommit=True, connect_timeout=5)
                with cc.cursor() as cur:
                    cur.execute("CREATE TABLE lp_probe (x LONG)")
                    cur.execute("DROP TABLE lp_probe")
                return i
            except Exception:
                pass
            finally:
                if cc is not None:
                    cc.close()
        time.sleep(0.25)
    raise RuntimeError("no leader")


def copy_rows(cur, table, n):
    for lo in range(0, n, 20000):
        hi = min(lo + 20000, n)
        buf = "".join(f"{x},{x}\n" for x in range(lo, hi)).encode()
        bio = io.BytesIO(buf)
        with cur.copy(f"COPY {table} FROM STDIN WITH (FORMAT csv)") as cp:
            while chunk := bio.read(1 << 20):
                cp.write(chunk)


def main():
    ok = False
    try:
        for i in (0, 1, 2):
            start_node(i)
        for p in PG + RP:
            wait_tcp(p)
        leader = find_leader()
        c = psycopg.connect(
            f"host=127.0.0.1 port={PG[leader]} user=esuyo dbname=postgres",
            autocommit=True, connect_timeout=10)
        result = dict(case=CASE, tag=TAG, binary=BIN)
        with c.cursor() as cur:
            cur.execute("CREATE TABLE t (a LONG, v LONG)")
            if CASE == "copy1m":
                n = 1_000_000
            elif CASE == "copyuq":
                cur.execute("CREATE UNIQUE INDEX uq_t ON t (a)")
                n = 200_000
            else:
                raise SystemExit("unknown case")
            t0 = time.perf_counter()
            copy_rows(cur, "t", n)
            result["seconds"] = round(time.perf_counter() - t0, 3)
            count = cur.execute("SELECT count(*) FROM t").fetchone()[0]
            result.update(rows=count)
            result["rows_per_sec"] = round(count / result["seconds"], 1)
        c.close()
        print("RESULT " + json.dumps(result, sort_keys=True), flush=True)
        ok = True
    finally:
        stop_all()
        if ok:
            shutil.rmtree(BASE, ignore_errors=True)


if __name__ == "__main__":
    main()
