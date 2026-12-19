#!/usr/bin/env python3
"""Main-vs-branch throughput alternation bench (wedge3 round 2).

Modes:
  single: one standalone server; shapes:
    insert_single_50k, executemany_100k, multirow_70k (70x1000),
    copy_1m (1000x1000-row COPY), upd_del_auto_20k (10k UPDATE + 10k
    DELETE autocommit on seeded keyed table), upd_del_tx (200 tx x
    50 upd+50 del), point_select_20k, aggregate_x20.
  raft: 3-node Raft cluster; insert_single_20k autocommit to leader.
Prints one JSON line per shape: {"label":..,"shape":..,"secs":..,"n":..}
Run each invocation under ~/bench/run/quiet on the laptop.
"""
import argparse
import json
import os
import pathlib
import subprocess
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu
import psycopg


def connect(port, autocommit=True):
    return psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=5", autocommit=autocommit)


def wait_pg(port, proc, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            raise SystemExit(f"server exited {proc.returncode}")
        try:
            connect(port).close()
            return
        except Exception:
            time.sleep(0.2)
    raise SystemExit("server did not start")


def emit(label, shape, secs, n):
    print(json.dumps({"label": label, "shape": shape, "secs": round(secs, 3), "n": n}), flush=True)


def wanted(shape):
    return ONLY is None or shape in ONLY


ONLY = None


def shapes(conn, label):
    cur = conn.cursor()
    cur.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
    cur.execute("CREATE TABLE k (id LONG PRIMARY KEY, v LONG)")

    if wanted("insert_single_50k"):
        t0 = time.perf_counter()
        for i in range(50_000):
            cur.execute("INSERT INTO t VALUES ('2026-12-01 10:00:00','AAPL',1.5,%s)", (i,))
        emit(label, "insert_single_50k", time.perf_counter() - t0, 50_000)

    if wanted("executemany_100k"):
        t0 = time.perf_counter()
        cur.executemany("INSERT INTO t VALUES ('2026-12-01 10:00:00','AAPL',1.5,%s)", [(i,) for i in range(100_000)])
        emit(label, "executemany_100k", time.perf_counter() - t0, 100_000)

    if wanted("multirow_70k"):
        t0 = time.perf_counter()
        for s in range(70):
            vals = ",".join("('2026-12-01 10:00:00','AAPL',1.5,%d)" % (s * 1000 + i) for i in range(1000))
            cur.execute(f"INSERT INTO t VALUES {vals}")
        emit(label, "multirow_70k", time.perf_counter() - t0, 70_000)

    if wanted("copy_1m"):
        row = b"2026-12-01 10:00:00\tAAPL\t1.5\t1\n" * 1000
        t0 = time.perf_counter()
        for _ in range(1000):
            with cur.copy("COPY t FROM STDIN") as cp:
                cp.write(row)
        emit(label, "copy_1m", time.perf_counter() - t0, 1_000_000)

    # seed keyed table via COPY-less batch inserts (untimed)
    for s in range(20):
        vals = ",".join("(%d,%d)" % (s * 1000 + i, i) for i in range(1000))
        cur.execute(f"INSERT INTO k VALUES {vals}")

    if wanted("upd_del_auto_20k"):
        t0 = time.perf_counter()
        for i in range(10_000):
            cur.execute("UPDATE k SET v = v + 1 WHERE id = %s", (i,))
        for i in range(10_000, 20_000):
            cur.execute("DELETE FROM k WHERE id = %s", (i,))
        emit(label, "upd_del_auto_20k", time.perf_counter() - t0, 20_000)

    if wanted("upd_del_tx_20k"):
        tx = connect(conn.info.port, autocommit=False)
        tcur = tx.cursor()
        t0 = time.perf_counter()
        for b in range(200):
            for i in range(50):
                tcur.execute("UPDATE k SET v = v + 1 WHERE id = %s", (b * 50 + i,))
            for i in range(50):
                tcur.execute("DELETE FROM k WHERE id = %s", (10000 + b * 50 + i,))
            tx.commit()
        emit(label, "upd_del_tx_20k", time.perf_counter() - t0, 20_000)
        tx.close()

    if wanted("point_select_20k"):
        t0 = time.perf_counter()
        for i in range(20_000):
            cur.execute("SELECT v FROM k WHERE id = %s", (i % 10000,)).fetchone()
        emit(label, "point_select_20k", time.perf_counter() - t0, 20_000)

    if wanted("aggregate_x20"):
        t0 = time.perf_counter()
        for _ in range(20):
            cur.execute("SELECT sym, COUNT(*), SUM(qty), AVG(px) FROM t GROUP BY sym").fetchall()
        emit(label, "aggregate_x20", time.perf_counter() - t0, 20)


def run_single(args):
    proc = cu.spawn([args.binary, "--data-dir", args.datadir, "--listen", f"127.0.0.1:{args.port}",
                     "--auth", "trust", "--user", "esuyo", "--max-connections", "50"],
                    pathlib.Path(args.datadir).parent / "server.log")
    try:
        wait_pg(args.port, proc)
        with connect(args.port) as conn:
            shapes(conn, args.label)
    finally:
        cu.terminate(proc)


def run_raft(args):
    root = pathlib.Path(args.datadir)
    root.mkdir(parents=True, exist_ok=True)
    sec = root / "secret.txt"
    sec.write_text("wedge-perf-secret\n")
    ports = {1: args.port, 2: args.port + 1, 3: args.port + 2}
    rports = {1: args.port + 3, 2: args.port + 4, 3: args.port + 5}
    procs = {}
    try:
        for nid in (1, 2, 3):
            a = [args.binary, "--data-dir", str(root / f"node{nid}"),
                 "--listen", f"127.0.0.1:{ports[nid]}", "--auth", "trust", "--user", "esuyo",
                 "--max-connections", "100", "--raft-id", str(nid),
                 "--raft-listen", f"127.0.0.1:{rports[nid]}", "--raft-election-timeout-ms", "1000-2000",
                 "--raft-heartbeat-ms", "150", "--raft-read-mode", "readindex",
                 "--cluster-secret-file", str(sec)]
            for p in (1, 2, 3):
                a += ["--raft-peer", f"{p}=127.0.0.1:{ports[p]}@127.0.0.1:{rports[p]}"]
            procs[nid] = cu.spawn(a, root / f"node{nid}.log")
            wait_pg(ports[nid], procs[nid])
        leader = None
        deadline = time.time() + 120
        while time.time() < deadline and leader is None:
            for nid in (1, 2, 3):
                try:
                    out = subprocess.run([args.binary, "admin", "--addr", f"127.0.0.1:{rports[nid]}",
                                          "status", "--cluster-secret-file", str(sec)],
                                         capture_output=True, text=True, timeout=10).stdout
                    if "raft_state=leader" in out:
                        leader = nid
                        break
                except Exception:
                    pass
            time.sleep(0.3)
        if leader is None:
            raise SystemExit("no leader")
        with connect(ports[leader]) as conn:
            cur = conn.cursor()
            cur.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            t0 = time.perf_counter()
            for i in range(20_000):
                cur.execute("INSERT INTO t VALUES ('2026-12-01 10:00:00','AAPL',1.5,%s)", (i,))
            emit(args.label, "raft_insert_single_20k", time.perf_counter() - t0, 20_000)
    finally:
        cu.terminate_all(procs)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--label", required=True)
    ap.add_argument("--mode", choices=["single", "raft"], default="single")
    ap.add_argument("--datadir", required=True)
    ap.add_argument("--port", type=int, default=22161)
    ap.add_argument("--only", default=None, help="comma-separated shape names")
    args = ap.parse_args()
    global ONLY
    ONLY = set(args.only.split(",")) if args.only else None
    if args.mode == "single":
        run_single(args)
    else:
        run_raft(args)


if __name__ == "__main__":
    main()
