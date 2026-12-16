#!/usr/bin/env python3
"""Timing cases for review/perf6. Usage: bench_perf6.py <binary> <case> <tag>.
Standalone, loopback port 19890 only. Run under ~/bench/run/quiet."""
import os, sys, io, json, pathlib, shutil, subprocess, time, socket, threading
import psycopg

BIN, CASE, TAG = sys.argv[1], sys.argv[2], sys.argv[3]
PORT = 19890
BASE = pathlib.Path(os.path.expanduser(f"~/bench/bench-perf6/{TAG}"))
shutil.rmtree(BASE, ignore_errors=True)
BASE.mkdir(parents=True)
LOG = open(BASE / "srv.log", "ab")
srv = subprocess.Popen([BIN, "--data-dir", str(BASE / "data"), "--auth", "trust",
                        "--listen", f"127.0.0.1:{PORT}", "--wal-sync", "batch"],
                       stdout=LOG, stderr=LOG, start_new_session=True)


def conn():
    for _ in range(600):
        if srv.poll() is not None:
            raise RuntimeError("server exited")
        try:
            return psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=postgres",
                                   autocommit=True, connect_timeout=10)
        except Exception:
            time.sleep(0.1)
    raise RuntimeError("port never came up")


def copy_rows(cur, table, lo, hi, cols=2):
    buf = io.BytesIO()
    for i in range(lo, hi, 20000):
        buf.write("".join(f"{x},{x}\n" for x in range(i, min(i + 20000, hi))).encode())
        buf.seek(0)
        with cur.copy(f"COPY {table} FROM STDIN WITH (FORMAT csv)") as cp:
            while ch := buf.read(1 << 20):
                cp.write(ch)
        buf = io.BytesIO()


try:
    c = conn()
    cur = c.cursor()
    result = dict(case=CASE, tag=TAG, binary=BIN)
    t0 = time.perf_counter()
    if CASE == "insert100k":
        cur.execute("CREATE TABLE t (a LONG, v LONG)")
        for i in range(100000):
            cur.execute(f"INSERT INTO t VALUES ({i},{i})")
        n = cur.execute("SELECT count(*) FROM t").fetchone()[0]
        result.update(rows=n)
    elif CASE == "copy5m":
        cur.execute("CREATE TABLE t (a LONG, v LONG)")
        copy_rows(cur, "t", 0, 5_000_000)
        n = cur.execute("SELECT count(*) FROM t").fetchone()[0]
        result.update(rows=n)
    elif CASE == "copyuq":
        cur.execute("CREATE TABLE t (a LONG, v LONG)")
        cur.execute("CREATE UNIQUE INDEX uq_t ON t (a)")
        copy_rows(cur, "t", 0, 1_000_000)
        n = cur.execute("SELECT count(*) FROM t").fetchone()[0]
        result.update(rows=n)
    elif CASE == "insertuq":
        cur.execute("CREATE TABLE t (a LONG, v LONG)")
        cur.execute("CREATE UNIQUE INDEX uq_t ON t (a)")
        for i in range(100000):
            cur.execute(f"INSERT INTO t VALUES ({i},{i})")
        n = cur.execute("SELECT count(*) FROM t").fetchone()[0]
        result.update(rows=n)
    elif CASE == "mixed8":
        cur.execute("CREATE TABLE t (a LONG, v LONG)")
        res = {}
        def w(k):
            cc = conn(); cu = cc.cursor()
            n = 0
            end = time.perf_counter() + 30
            while time.perf_counter() < end:
                try:
                    cu.execute(f"INSERT INTO t VALUES ({k*100000+n},{n})")
                    n += 1
                    if n % 20 == 0:
                        cu.execute("SELECT count(*) FROM t").fetchone()
                except Exception:
                    break
            res[k] = n
            cc.close()
        ths = [threading.Thread(target=w, args=(k,), daemon=True) for k in range(8)]
        for th in ths: th.start()
        for th in ths: th.join(timeout=45)
        n = cur.execute("SELECT count(*) FROM t").fetchone()[0]
        result.update(rows=n, per_client=res)
    else:
        raise SystemExit("unknown case")
    result["seconds"] = round(time.perf_counter() - t0, 3)
    result["rows_per_sec"] = round(result["rows"] / result["seconds"], 1)
    print("RESULT " + json.dumps(result, sort_keys=True), flush=True)
    c.close()
finally:
    srv.terminate()
    try: srv.wait(timeout=15)
    except Exception: srv.kill()
