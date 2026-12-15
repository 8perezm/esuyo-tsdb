"""Timing checks for documented supported shapes at 20k/40k/80k rows.

Runs only against the esuyo server (the speed claims are about its
decorrelation).  Also checks that unsupported shapes fail fast at 20k instead
of hanging.  All statements are SIGALRM-bounded.
"""
from __future__ import annotations

import argparse
import json
import signal
import time
from pathlib import Path

import psycopg

ES = "host=127.0.0.1 port=19910 dbname=esuyo user=esuyo"
SETUP_TIMEOUT = 60.0
QUERY_TIMEOUT = 120.0


class _Timeout(Exception):
    pass


def _alarm(signum, frame):
    raise _Timeout()


def timed(cur, sql, secs):
    signal.setitimer(signal.ITIMER_REAL, secs)
    t0 = time.time()
    try:
        cur.execute(sql)
        rows = cur.fetchall() if cur.description else []
        return dict(ok=True, ms=(time.time() - t0) * 1000, rows=len(rows),
                    checksum=sum(float(r[0]) for r in rows if isinstance(r[0], (int, float))))
    except BaseException as e:  # noqa: BLE001
        return dict(ok=False, ms=(time.time() - t0) * 1000,
                    err=str(e).splitlines()[0][:160] if not isinstance(e, _Timeout) else "TIMEOUT")
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)


def build(cur, n: int) -> float:
    t0 = time.time()
    for sql in [
        "DROP TABLE IF EXISTS so", "DROP TABLE IF EXISTS si",
        "CREATE TABLE so (id INT, k INT, ts TIMESTAMP, v INT, tv INT, lo INT, hi INT)",
        "CREATE TABLE si (id INT, k INT, ts TIMESTAMP, v INT, tv INT, lo INT, hi INT)",
    ]:
        timed(cur, sql, SETUP_TIMEOUT)
    chunk = 500
    for table in ("so", "si"):
        for start in range(0, n, chunk):
            m = min(chunk, n - start)
            vals = []
            for j in range(m):
                i = start + j
                k = i % 50
                sec = (i // 50) % 86400
                ts = f"2024-01-01 {sec // 3600:02d}:{(sec // 60) % 60:02d}:{sec % 60:02d}"
                vals.append(f"({i},{k},'{ts}',{i % 97},{k * 7 + 1},1,2)")
            timed(cur, f"INSERT INTO {table} VALUES " + ",".join(vals), SETUP_TIMEOUT)
    return time.time() - t0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="scaling.json")
    ap.add_argument("--sizes", default="20000,40000,80000")
    args = ap.parse_args()
    cur = psycopg.connect(ES, autocommit=True).cursor()
    sizes = [int(x) for x in args.sizes.split(",")]

    queries = [
        ("exists_corr",
         "SELECT count(*) FROM so WHERE EXISTS (SELECT 1 FROM si WHERE si.k = so.k)"),
        ("scalar_agg_corr",
         "SELECT sum(v) FROM (SELECT (SELECT max(si.v) FROM si WHERE si.k = so.k) AS v FROM so) s"),
        ("asof_scalar",
         "SELECT sum(v) FROM (SELECT (SELECT si.tv FROM si WHERE si.k = so.k "
         "AND si.ts <= so.ts ORDER BY si.ts DESC LIMIT 1) AS v FROM so) s"),
        ("lateral_limit2",
         "SELECT count(*) FROM so, LATERAL (SELECT si.v FROM si WHERE si.k = so.k "
         "ORDER BY si.ts DESC LIMIT 2) s"),
        ("in_corr",
         "SELECT count(*) FROM so WHERE so.v IN (SELECT si.v FROM si WHERE si.k = so.k)"),
    ]
    results = {}
    for n in sizes:
        gen = build(cur, n)
        row = dict(rows=n, gen_s=round(gen, 2), queries={})
        for name, sql in queries:
            warm = timed(cur, sql, QUERY_TIMEOUT)
            r = timed(cur, sql, QUERY_TIMEOUT)
            row["queries"][name] = dict(ms=round(r["ms"], 1), ok=r.get("ok", False),
                                        checksum=r.get("checksum"), err=r.get("err"))
            print(f"n={n:>6} {name:18s} {r['ms']:9.1f} ms ok={r.get('ok')} "
                  f"checksum={r.get('checksum')}", flush=True)
        if n == sizes[0]:
            for name, sql in [
                ("unsupported_scalar_non_eq",
                 "SELECT so.id, (SELECT si.v FROM si WHERE si.k > so.k) FROM so"),
                ("unsupported_lateral_tvf",
                 "SELECT so.id, g FROM so, LATERAL generate_series(so.lo, so.hi) g"),
                ("unsupported_lateral_limit_no_order",
                 "SELECT so.id, s.v FROM so, LATERAL (SELECT si.v FROM si WHERE si.k = so.k LIMIT 2) s"),
            ]:
                r = timed(cur, sql, 10.0)
                row["queries"][name] = dict(ms=round(r["ms"], 1), ok=r.get("ok", False),
                                            err=r.get("err"))
                print(f"n={n:>6} {name:18s} {r['ms']:9.1f} ms ok={r.get('ok')} "
                      f"err={r.get('err')}", flush=True)
        results[str(n)] = row
    Path(args.out).write_text(json.dumps(results, indent=2))
    print("written", args.out)


if __name__ == "__main__":
    main()
