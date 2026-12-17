#!/usr/bin/env python3
"""Round 4 performance benchmark on the quiet laptop.

Usage: python3 perf_roles4.py <binary> <port> <tag> [rows=5000000] [inserts=100000]
Starts a private trust server, loads rows via COPY, measures:
  * aggregate count/sum/avg/min/max as superuser (5 timed runs after 2 warmups)
  * same aggregate as granted role perf_r (5 timed runs after warmups)
  * point SELECT WHERE a = <const> as superuser and perf_r (9 runs)
  * 100k single-row pipelined INSERTs (superuser)
Writes ~/bench/wt-review-roles4-perf/<tag>.json and stops its own server.
Run under ~/bench/run/quiet.
"""
from __future__ import annotations
import json, os, subprocess, sys, time
import psycopg

ROOT = os.path.expanduser("~/bench/wt-review-roles4-perf")


def wait_up(port, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        try:
            c = psycopg.connect(host="127.0.0.1", port=port, user="esuyo",
                                dbname="esuyo", connect_timeout=1)
            c.close()
            return True
        except Exception:
            time.sleep(0.2)
    return False


def bench(fn, reps=5, warm=2):
    for _ in range(warm):
        fn()
    ts = []
    for _ in range(reps):
        t0 = time.perf_counter()
        fn()
        ts.append((time.perf_counter() - t0) * 1000.0)
    ts.sort()
    return dict(best=ts[0], median=ts[len(ts) // 2], all=ts)


def main():
    binary, port, tag = sys.argv[1], int(sys.argv[2]), sys.argv[3]
    rows = int(sys.argv[4]) if len(sys.argv) > 4 else 5_000_000
    inserts = int(sys.argv[5]) if len(sys.argv) > 5 else 100_000
    os.makedirs(ROOT, exist_ok=True)
    CSV = ROOT + "/rows%d.csv" % rows
    if not os.path.exists(CSV):
        tmp = CSV + ".tmp"
        with open(tmp, "w") as f:
            for i in range(rows):
                f.write("%d\tsym%d\t%.4f\n" % (i, i % 100, (i % 1000) * 0.5))
        os.replace(tmp, CSV)
    datadir = ROOT + "/data-" + tag
    srv = subprocess.Popen(
        [binary, "--data-dir", datadir, "--listen", "127.0.0.1:%d" % port,
         "--auth", "trust", "--user", "esuyo"],
        stdout=open(ROOT + "/" + tag + ".log", "w"), stderr=subprocess.STDOUT)
    result = dict(tag=tag, binary=binary, port=port, rows=rows, inserts=inserts)
    try:
        assert wait_up(port), "server did not start"
        c = psycopg.connect(host="127.0.0.1", port=port, user="esuyo",
                            dbname="esuyo", autocommit=True, connect_timeout=5)
        c.execute("CREATE TABLE perf_t (a LONG, b SYMBOL, c DOUBLE)")
        t0 = time.perf_counter()
        with c.cursor() as cur:
            with cur.copy("COPY perf_t FROM STDIN") as cp:
                with open(CSV) as f:
                    while True:
                        chunk = f.read(1 << 20)
                        if not chunk:
                            break
                        cp.write(chunk)
        result["copy_load_ms"] = (time.perf_counter() - t0) * 1000.0
        result["loaded_rows"] = c.execute("SELECT count(*) FROM perf_t").fetchone()[0]

        agg = "SELECT count(*), sum(a), avg(c), min(c), max(c) FROM perf_t"
        point = "SELECT a, b, c FROM perf_t WHERE a = 2500000"
        result["agg_superuser_ms"] = bench(lambda: c.execute(agg).fetchone())
        result["point_superuser_ms"] = bench(lambda: c.execute(point).fetchone(), reps=9, warm=2)

        try:
            c.execute("CREATE ROLE perf_r LOGIN")
            c.execute("GRANT SELECT ON perf_t TO perf_r")
            result["role_setup"] = "ok"
        except Exception as e:
            result["role_setup_error"] = str(e)[:200]
        c.close()

        if result.get("role_setup") == "ok":
            rc = psycopg.connect(host="127.0.0.1", port=port, user="perf_r",
                                 dbname="esuyo", autocommit=True, connect_timeout=5)
            result["agg_role_ms"] = bench(lambda: rc.execute(agg).fetchone())
            result["point_role_ms"] = bench(lambda: rc.execute(point).fetchone(), reps=9, warm=2)
            rc.close()

        ic = psycopg.connect(host="127.0.0.1", port=port, user="esuyo",
                             dbname="esuyo", autocommit=True, connect_timeout=5)
        ic.execute("CREATE TABLE ins_t (a LONG)")
        t0 = time.perf_counter()
        with ic.pipeline():
            for i in range(inserts):
                ic.execute("INSERT INTO ins_t VALUES (%d)" % i)
        result["inserts_ms"] = (time.perf_counter() - t0) * 1000.0
        result["inserts_per_sec"] = inserts / (result["inserts_ms"] / 1000.0)
        # grant SELECT on ins_t and measure point select on inserted rows as role
        if result.get("role_setup") == "ok":
            ic.execute("GRANT SELECT ON ins_t TO perf_r")
            rc = psycopg.connect(host="127.0.0.1", port=port, user="perf_r",
                                 dbname="esuyo", autocommit=True, connect_timeout=5)
            res = bench(lambda: rc.execute("SELECT a FROM ins_t WHERE a = 50000").fetchone(),
                        reps=9, warm=2)
            result["ins_point_role_ms"] = res
            rc.close()
        result["ins_point_superuser_ms"] = bench(
            lambda: ic.execute("SELECT a FROM ins_t WHERE a = 50000").fetchone(),
            reps=9, warm=2)
        ic.close()
    finally:
        srv.terminate()
        try:
            srv.wait(timeout=10)
        except subprocess.TimeoutExpired:
            srv.kill(); srv.wait()
    with open(ROOT + "/" + tag + ".json", "w") as f:
        json.dump(result, f, indent=1)
    print(json.dumps(result, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
