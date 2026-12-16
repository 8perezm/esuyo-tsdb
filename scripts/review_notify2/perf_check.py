"""Plain SELECT/INSERT overhead check: pre-fix control vs build under review.

Adapted from scripts/review_notify/perf_tests.py for ports 19850 (old) and
19851 (new). 5M-row aggregate + 100k alternating single-row inserts.
"""
import os
import sys
import time
import traceback

sys.path.insert(0, os.path.dirname(__file__))
from rn2 import conn, sql, res, NEW_PORT, OLD_PORT

OLD = OLD_PORT
NEW = NEW_PORT
N_ROWS = int(os.environ.get("RN2_PERF_ROWS", "5000000"))
N_INS = int(os.environ.get("RN2_PERF_INS", "100000"))


def seed(port):
    with conn(port) as c:
        for s in ("DROP TABLE IF EXISTS perf_t", "CREATE TABLE perf_t(id LONG, v DOUBLE)"):
            sql(c, s)


def load(port, n):
    import psycopg
    seed(port)
    t0 = time.time()
    with psycopg.connect(f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo",
                         autocommit=True) as c:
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


def agg(port, reps=5):
    with conn(port) as c:
        times = []
        val = None
        for _ in range(reps):
            t0 = time.time()
            val = sql(c, "SELECT count(*), sum(v) FROM perf_t")[0]
            times.append(time.time() - t0)
        return min(times), val, times


def inserts(port, n, chunk=10000):
    with conn(port) as c:
        t0 = time.time()
        for base in range(0, n, chunk):
            with c.cursor() as cur:
                top = min(base + chunk, n)
                for i in range(base, top):
                    cur.execute("INSERT INTO perf_t(id,v) VALUES (%s,%s)",
                                (i + 10_000_000, 1.5))
        return time.time() - t0


def main():
    for port, tag in [(OLD, "old"), (NEW, "new")]:
        try:
            t = load(port, N_ROWS)
            print(f"[LOAD] {tag}: {N_ROWS} rows in {t:.2f}s ({N_ROWS/t:,.0f} rows/s)",
                  flush=True)
        except Exception:
            traceback.print_exc()
    # Warm both once before measuring.
    for port in (OLD, NEW):
        try:
            agg(port, reps=1)
        except Exception:
            traceback.print_exc()
    r = {}
    for port, tag in [(OLD, "old"), (NEW, "new")]:
        try:
            t, v, allt = agg(port)
            r[tag] = t
            print(f"[AGG] {tag}: min={t:.4f}s all={['%.4f' % x for x in allt]} value={v}",
                  flush=True)
        except Exception:
            traceback.print_exc()
    if len(r) == 2:
        ratio = r["new"] / r["old"] if r["old"] else 0
        res("5M aggregate overhead ~zero", ratio < 1.20, "<1.20x",
            f"old={r['old']:.4f}s new={r['new']:.4f}s ratio={ratio:.3f}", "MEDIUM")
    # Alternating 10k chunks of 100k single-row inserts.
    step = 10000
    acc = {"old": [], "new": []}
    ports = {"old": OLD, "new": NEW}
    for base in range(0, N_INS, step):
        for tag in ("old", "new"):
            try:
                t = inserts(ports[tag], step)
                acc[tag].append(t)
            except Exception:
                traceback.print_exc()
    a_old = sum(acc["old"])
    a_new = sum(acc["new"])
    print(f"[INS] old={a_old:.2f}s new={a_new:.2f}s "
          f"({N_INS/a_old:,.0f} vs {N_INS/a_new:,.0f} rows/s)", flush=True)
    if a_old > 0:
        ratio = a_new / a_old
        res("100k single-row inserts overhead ~zero", ratio < 1.20, "<1.20x",
            f"old={a_old:.2f}s new={a_new:.2f}s ratio={ratio:.3f}", "MEDIUM")
    print("=== DONE perf_check ===", flush=True)


if __name__ == "__main__":
    main()
