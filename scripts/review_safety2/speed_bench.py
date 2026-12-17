#!/usr/bin/env python3
"""Review-owned speed probe: one shape per invocation, release A/B.

Usage: ESUYO_BIN=<binary> PYTHONPATH=$HOME/bench/pyclient \
  python3 speed_bench.py <shape> <tag>
Prints one JSON line: seconds and rows/s for the timed phase only.
"""
from __future__ import annotations

import json
import os
import pathlib
import random
import shutil
import socket
import subprocess
import sys
import threading
import time

import psycopg

BIN = os.environ["ESUYO_BIN"]
shape, tag = sys.argv[1], sys.argv[2]
ROOT = pathlib.Path(os.path.expanduser("~/bench/wt-review-safety2/speed-work"))
BASE = ROOT / tag
shutil.rmtree(BASE, ignore_errors=True)
BASE.mkdir(parents=True)


def free_port():
    r = random.Random(hash(tag) & 0xffffffff)
    for _ in range(200):
        p = r.randrange(20000, 20050)
        s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind(("127.0.0.1", p)); s.close(); return p
        except OSError:
            s.close()
    raise RuntimeError("no port")


PORT = free_port()
DSN = f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo"
lf = open(BASE / "srv.log", "wb")
proc = subprocess.Popen(
    [BIN, "--data-dir", str(BASE / "data"), "--listen", f"127.0.0.1:{PORT}",
     "--auth", "trust", "--wal-sync", "batch"],
    stdout=lf, stderr=lf, start_new_session=True, close_fds=True)


def up(timeout=30):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited {proc.returncode}")
        try:
            psycopg.connect(DSN, autocommit=True, connect_timeout=2).close()
            return
        except Exception:
            time.sleep(0.15)
    raise RuntimeError("server did not start")


def conn():
    return psycopg.connect(DSN, autocommit=True)


try:
    up()
    c = conn()
    out = {"binary": BIN, "shape": shape, "tag": tag}
    if shape == "insert1":
        c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        rows = 100000
        cur = c.cursor(); t0 = time.perf_counter()
        for i in range(rows):
            cur.execute(f"INSERT INTO t VALUES ({i},'2026-12-11 10:00:00','S{i%5}',{i}.5)")
        dt = time.perf_counter() - t0
        out.update(rows=rows, seconds=round(dt, 3), rate=round(rows / dt, 1),
                   counted=c.execute("SELECT count(*) FROM t").fetchone()[0])
    elif shape == "execmany":
        c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        rows = 50000
        data = [(i, "2026-12-11 10:00:00", f"S{i%5}", i + 0.5) for i in range(rows)]
        cur = c.cursor(); t0 = time.perf_counter()
        cur.executemany("INSERT INTO t VALUES (%s,%s,%s,%s)", data)
        dt = time.perf_counter() - t0
        out.update(rows=rows, seconds=round(dt, 3), rate=round(rows / dt, 1),
                   counted=c.execute("SELECT count(*) FROM t").fetchone()[0])
    elif shape == "copy5m":
        c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        rows = 5000000

        def gen():
            for i in range(rows):
                yield f"{i}\t2026-12-11 10:00:00\tS{i%5}\t{i}.5\n"
        t0 = time.perf_counter()
        with c.cursor().copy("COPY t FROM STDIN WITH (FORMAT text)") as cp:
            for line in gen():
                cp.write(line)
        dt = time.perf_counter() - t0
        out.update(rows=rows, seconds=round(dt, 3), rate=round(rows / dt, 1),
                   counted=c.execute("SELECT count(*) FROM t").fetchone()[0])
    elif shape in ("sampleby", "decimal_agg"):
        rows = 2000000
        c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE, px2 DOUBLE)")
        with c.cursor().copy("COPY t FROM STDIN WITH (FORMAT text)") as cp:
            for i in range(rows):
                cp.write(f"{i}\t2026-12-11 10:{(i//60)%60:02d}:{i%60:02d}\tS{i%50}\t{i}.5\t{(i%97)+1}.25\n")
        if shape == "sampleby":
            q = ("SELECT ts, sym, avg(px), sum(px2), count(*) FROM t "
                 "SAMPLE BY 1m ORDER BY ts, sym")
        else:
            q = ("SELECT sym, sum(px * 1.0000000001), avg(px / 3.0), "
                 "sum(px2 * 0.125), avg(px % 7.0), sum(px * px2 / 11.0) "
                 "FROM t GROUP BY sym ORDER BY sym")
        cur = c.cursor(); t0 = time.perf_counter()
        cur.execute(q)
        n = len(cur.fetchall())
        dt = time.perf_counter() - t0
        out.update(rows=rows, seconds=round(dt, 3), out_rows=n)
    elif shape == "dropcycle":
        # DROP/CREATE name-reuse cycle time over many dates/partitions
        dates = [f"2026-12-{d:02d}" for d in range(1, 13)]
        c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        with c.cursor().copy("COPY t FROM STDIN WITH (FORMAT text)") as cp:
            for d, date in enumerate(dates):
                for i in range(1000):
                    cp.write(f"{d*1000+i}\t{date} 10:00:00\tS{i%5}\t{i}.5\n")
        cycles = 20
        t0 = time.perf_counter()
        for k in range(cycles):
            c.execute("DROP TABLE t")
            c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            with c.cursor().copy("COPY t FROM STDIN WITH (FORMAT text)") as cp:
                for d, date in enumerate(dates):
                    for i in range(1000):
                        cp.write(f"{k*100000+d*1000+i}\t{date} 10:00:00\tS{i%5}\t{i}.5\n")
        dt = time.perf_counter() - t0
        out.update(rows=cycles, seconds=round(dt, 3),
                   cycles_per_s=round(cycles / dt, 2),
                   counted=c.execute("SELECT count(*) FROM t").fetchone()[0])
    elif shape == "readload":
        c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        with c.cursor().copy("COPY t FROM STDIN WITH (FORMAT text)") as cp:
            for i in range(200000):
                cp.write(f"{i}\t2026-12-11 10:00:00\tS{i%5}\t{i}.5\n")
        stop = threading.Event()
        errs = []
        qcount = [0]

        def reader():
            rc = conn()
            try:
                while not stop.is_set():
                    try:
                        rc.execute("SELECT sym, avg(px), count(*) FROM t GROUP BY sym").fetchall()
                        qcount[0] += 1
                    except Exception as e:
                        errs.append(str(e)[:80])
            finally:
                rc.close()

        ths = [threading.Thread(target=reader) for _ in range(8)]
        for t in ths: t.start()
        rows = 5000
        wc = conn(); t0 = time.perf_counter()
        for i in range(rows):
            wc.execute(f"INSERT INTO t VALUES ({200000+i},'2026-12-11 10:00:00','W',{i}.5)")
        dt = time.perf_counter() - t0
        stop.set()
        for t in ths: t.join(timeout=10)
        out.update(rows=rows, seconds=round(dt, 3), rate=round(rows / dt, 1),
                   queries=qcount[0], reader_errors=len(errs))
    else:
        raise SystemExit("bad shape " + shape)
    c.close()
    print(json.dumps(out), flush=True)
finally:
    try:
        proc.terminate(); proc.wait(timeout=10)
    except Exception:
        try: proc.kill()
        except Exception: pass
