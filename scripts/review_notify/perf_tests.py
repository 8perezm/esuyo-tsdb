"""Perf control: int10 (19812) vs int11 (19811) on plain SELECT/INSERT paths.

5M-row aggregate via COPY, then 100k single-row inserts alternating in
10k chunks to control for machine drift. Reports per-phase wall time.
"""
import os
import sys
import time
import traceback
sys.path.insert(0, os.path.dirname(__file__))
from rn_common import conn, sql, result

OLD = int(os.environ.get("RN_OLD_PORT", "19812"))
NEW = int(os.environ.get("RN_PORT", "19811"))
N_ROWS = int(os.environ.get("RN_PERF_ROWS", "5000000"))
N_INS = int(os.environ.get("RN_PERF_INS", "100000"))


def seed(port):
    with conn(port=port) as c:
        for s in ("DROP TABLE IF EXISTS perf_t", "CREATE TABLE perf_t(id LONG, v DOUBLE)"):
            sql(c, s)


def load(port, n):
    import psycopg
    seed(port)
    t0 = time.time()
    with psycopg.connect(f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo", autocommit=True) as c:
        with c.cursor() as cur:
            with cur.copy("COPY perf_t FROM STDIN") as cp:
                buf = []
                for i in range(n):
                    buf.append(f"{i}\t{i % 97}.5\n")
                    if len(buf) >= 10000:
                        cp.write("".join(buf)); buf = []
                if buf:
                    cp.write("".join(buf))
    return time.time() - t0


def agg(port, reps=3):
    with conn(port=port) as c:
        times = []
        val = None
        for _ in range(reps):
            t0 = time.time()
            val = sql(c, "SELECT count(*), sum(v) FROM perf_t")[0]
            times.append(time.time() - t0)
        return min(times), val


def inserts(port, n, chunk=10000):
    with conn(port=port) as c:
        t0 = time.time()
        for base in range(0, n, chunk):
            with c.cursor() as cur:
                for i in range(base, min(base + chunk, n)):
                    cur.execute("INSERT INTO perf_t(id,v) VALUES (%s,%s)", (i + 10_000_000, 1.5))
        return time.time() - t0


def main():
    for port, tag in [(OLD, "int10"), (NEW, "int11")]:
        try:
            t = load(port, N_ROWS)
            print(f"[LOAD] {tag}: {N_ROWS} rows in {t:.2f}s ({N_ROWS/t:,.0f} rows/s)", flush=True)
        except Exception:
            traceback.print_exc()
    r = {}
    for port, tag in [(OLD, "int10"), (NEW, "int11")]:
        try:
            t, v = agg(port)
            r[tag] = t
            print(f"[AGG] {tag}: {t:.4f}s value={v}", flush=True)
        except Exception:
            traceback.print_exc()
    if len(r) == 2:
        ratio = r["int11"] / r["int10"] if r["int10"] else 0
        result("5M aggregate overhead ~zero", ratio < 1.20, "<1.20x",
               f"int10={r['int10']:.4f}s int11={r['int11']:.4f}s ratio={ratio:.3f}", "MEDIUM")
    # Alternating inserts
    step = 10000
    res = {"int10": [], "int11": []}
    ports = {"int10": OLD, "int11": NEW}
    for base in range(0, N_INS, step):
        for tag in ("int10", "int11"):
            try:
                t = inserts(ports[tag], step)
                res[tag].append(t)
            except Exception:
                traceback.print_exc()
    a10 = sum(res["int10"]); a11 = sum(res["int11"])
    print(f"[INS] int10={a10:.2f}s int11={a11:.2f}s "
          f"({N_INS/a10:,.0f} vs {N_INS/a11:,.0f} rows/s)", flush=True)
    if a10 > 0:
        ratio = a11 / a10
        result("100k single-row inserts overhead ~zero", ratio < 1.20, "<1.20x",
               f"ratio={ratio:.3f}", "MEDIUM")
    print("=== DONE perf_tests ===", flush=True)


if __name__ == "__main__":
    main()
