#!/usr/bin/env python3
"""Phase 7f Bug #21 repro: true-Raft commit latency with REAL binaries
and DEFAULT flags (no timeout overrides). Starts 3 esuyo-server nodes,
finds the leader by attempting CREATE TABLE, then times sequential
single-row and 100-row INSERTs, plus an 8-client aggregate.
Reports min/median/max. Kills its own processes by PID."""
import os
import pathlib
import statistics
import subprocess
import sys
import threading
import time

import psycopg

BIN_DIR = pathlib.Path(os.environ.get("ESUYO_TARGET", r"C:\Users\miguel\.cargo\target")) / "release"
EXE = str(BIN_DIR / ("esuyo-server.exe" if os.name == "nt" else "esuyo-server"))
ROOT = pathlib.Path(os.environ.get("ESUYO_LATENCY_ROOT", pathlib.Path(__file__).parent / "work_raft_latency"))
PG = {1: 16551, 2: 16552, 3: 16553}
RAFT = {1: 16561, 2: 16562, 3: 16563}
SECRET = b"7f-latency-repro-secret"


def dsn(port):
    return f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo connect_timeout=2"


def wait_pg(port, proc, timeout=30.0):
    # Bare TCP probe: a SQL liveness probe would hit the leader-read
    # gate and fail until all peers are up (quorum).
    import socket

    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited early rc={proc.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"pg port {port} never came up")


def stats(name, samples_ms):
    s = sorted(samples_ms)
    med = statistics.median(s)
    print(f"{name}: n={len(s)} min={s[0]:.2f}ms median={med:.2f}ms "
          f"p90={s[int(len(s) * 0.9)]:.2f}ms max={s[-1]:.2f}ms")


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    sec = ROOT / "secret.txt"
    sec.write_bytes(SECRET)
    procs = {}
    try:
        for nid in (1, 2, 3):
            args = [
                EXE,
                "--data-dir", str(ROOT / f"node{nid}"),
                "--listen", f"127.0.0.1:{PG[nid]}",
                "--auth", "trust",
                "--raft-id", str(nid),
                "--raft-listen", f"127.0.0.1:{RAFT[nid]}",
                "--cluster-secret-file", str(sec),
            ]
            for pid in (1, 2, 3):
                args += ["--raft-peer", f"{pid}=127.0.0.1:{PG[pid]}@127.0.0.1:{RAFT[pid]}"]
            log = open(ROOT / f"node{nid}.log", "ab")
            p = subprocess.Popen(args, stdout=log, stderr=log)
            procs[nid] = p
            wait_pg(PG[nid], p)
            print(f"started node {nid} pid={p.pid}")

        # Find leader: CREATE TABLE only succeeds there (or reports
        # "already exists" there on a reused data dir).
        leader = None
        t_end = time.time() + 30
        while time.time() < t_end and leader is None:
            for nid in (1, 2, 3):
                try:
                    with psycopg.connect(dsn(PG[nid]), autocommit=True) as c:
                        c.execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
                    leader = nid
                    break
                except Exception as e:
                    if "already exists" in str(e):
                        leader = nid
                        break
                    time.sleep(0.2)
        if leader is None:
            print("FAIL: no leader ever accepted CREATE TABLE")
            return 1
        print(f"leader = node {leader}")

        def timed_inserts(rows_per, count, port):
            samples = []
            with psycopg.connect(dsn(port), autocommit=True) as c:
                for i in range(count):
                    if rows_per == 1:
                        sql = "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 1)"
                    else:
                        vals = ",".join(
                            f"('2026-12-11 10:{j%60:02d}:00', {j})" for j in range(rows_per)
                        )
                        sql = f"INSERT INTO trades VALUES {vals}"
                    t0 = time.perf_counter()
                    c.execute(sql)
                    samples.append((time.perf_counter() - t0) * 1000.0)
            return samples

        stats("single-row sequential", timed_inserts(1, 60, PG[leader]))
        stats("100-row sequential", timed_inserts(100, 30, PG[leader]))

        # 8-client aggregate, 100-row inserts.
        agg = {"rows": 0, "iters": 0}
        lock = threading.Lock()

        def worker():
            done = 0
            with psycopg.connect(dsn(PG[leader]), autocommit=True) as c:
                for _ in range(50):
                    vals = ",".join("('2026-12-11 11:00:00', 7)" for _ in range(100))
                    c.execute(f"INSERT INTO trades VALUES {vals}")
                    done += 1
            with lock:
                agg["rows"] += done * 100
                agg["iters"] += done

        threads = [threading.Thread(target=worker) for _ in range(8)]
        t0 = time.perf_counter()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        elapsed = time.perf_counter() - t0
        print(f"8-client 100-row aggregate: {agg['rows'] / elapsed:,.0f} rows/s "
              f"({agg['rows']} rows in {elapsed:.2f}s)")
        return 0
    finally:
        for p in procs.values():
            try:
                p.kill()
            except Exception:
                pass


if __name__ == "__main__":
    sys.exit(main())
