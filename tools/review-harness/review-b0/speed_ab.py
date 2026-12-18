#!/usr/bin/env python3
"""One release speed probe (review-b0). Usage:
  ESUYO_BIN=<binary> python3 speed_ab.py <shape> <tag>
Runs the timed phase for >= 5 s, prints one JSON line. Data under /dev/shm.
"""
import json, os, pathlib, random, socket, subprocess, sys, time
import psycopg

BIN = os.environ["ESUYO_BIN"]
shape, tag = sys.argv[1], sys.argv[2]
ROOT = pathlib.Path("/dev/shm/review-b0-run")
BASE = ROOT / tag
BASE.mkdir(parents=True, exist_ok=True)
PORT = 23750 + (sum(ord(c) for c in tag) % 50)
DSN = f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo"
lf = open(BASE / "srv.log", "wb")
proc = subprocess.Popen(
    [BIN, "--data-dir", str(BASE / "data"), "--listen", f"127.0.0.1:{PORT}",
     "--auth", "trust", "--wal-sync", "batch"],
    stdout=lf, stderr=lf, start_new_session=True, close_fds=True)


def up(timeout=40):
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


def stop():
    try:
        proc.terminate()
    except Exception:
        pass
    try:
        proc.wait(timeout=15)
    except Exception:
        pass


try:
    up()
    c = psycopg.connect(DSN, autocommit=True)
    out = {"shape": shape, "tag": tag, "binary": os.path.basename(BIN)}
    t0 = time.perf_counter()
    if shape == "insert1":
        c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        cur = c.cursor(); n = 0
        while time.perf_counter() - t0 < 5.5:
            cur.execute(f"INSERT INTO t VALUES ({n},'2026-12-11 10:00:00','S{n%5}',{n}.5)")
            n += 1
    elif shape == "multirow":
        c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        cur = c.cursor(); n = 0
        while time.perf_counter() - t0 < 5.5:
            vals = ",".join(f"({n+i},'2026-12-11 10:00:00','S{(n+i)%5}',{n+i}.5)" for i in range(1000))
            cur.execute("INSERT INTO t VALUES " + vals)
            n += 1000
    elif shape == "execmany":
        c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        cur = c.cursor(); n = 0
        while time.perf_counter() - t0 < 5.5:
            data = [(n+i, "2026-12-11 10:00:00", f"S{(n+i)%5}", (n+i)+0.5) for i in range(2000)]
            cur.executemany("INSERT INTO t VALUES (%s,%s,%s,%s)", data)
            n += 2000
    elif shape == "copy1m":
        c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        n = 0
        while time.perf_counter() - t0 < 5.5:
            with c.cursor().copy("COPY t FROM STDIN WITH (FORMAT text)") as cp:
                for i in range(200000):
                    cp.write(f"{n+i}\t2026-12-11 10:00:00\tS{(n+i)%5}\t{n+i}.5\n")
            n += 200000
    elif shape in ("point_simple", "point_extended", "agg", "sampleby"):
        c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE, px2 DOUBLE)")
        with c.cursor().copy("COPY t FROM STDIN WITH (FORMAT text)") as cp:
            for i in range(200000):
                cp.write(f"{i}\t2026-12-11 10:{(i//60)%60:02d}:{i%60:02d}\tS{i%50}\t{i}.5\t{(i%97)+1}.25\n")
        if shape == "point_simple":
            q = "SELECT px FROM t WHERE id = 12345"
        elif shape == "point_extended":
            q = "SELECT px FROM t WHERE id = %s"
        elif shape == "sampleby":
            q = "SELECT ts, sym, avg(px), count(*) FROM t SAMPLE BY 1m ORDER BY ts, sym"
        else:
            q = "SELECT sym, sum(px), avg(px2), count(*) FROM t GROUP BY sym ORDER BY sym"
        cur = c.cursor(); n = 0
        if shape == "point_extended":
            while time.perf_counter() - t0 < 5.5:
                cur.execute(q, (n % 200000,)); cur.fetchall(); n += 1
        else:
            while time.perf_counter() - t0 < 5.5:
                cur.execute(q); cur.fetchall(); n += 1
    else:
        raise RuntimeError(f"unknown shape {shape}")
    dt = time.perf_counter() - t0
    out.update(seconds=round(dt, 3), iterations=n, rate=round(n / dt, 1))
    print(json.dumps(out))
except Exception as e:
    print(json.dumps({"shape": shape, "tag": tag, "error": f"{type(e).__name__}: {e}"}))
finally:
    stop()
