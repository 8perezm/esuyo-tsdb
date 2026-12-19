"""Performance comparison: old binary vs this branch's release build.

Usage: python3 perf_compare.py <binary> <port> <tag> <rows> <inserts>
Starts a private esuyo-server, loads N rows via COPY, times a 5M-style
aggregate as superuser and as a granted role, then times K single-row
INSERTs (psycopg pipeline mode). Writes <tag>.json and stops its own server.

Run under quiet/slot lock, outside any cargo build/test.
"""
from __future__ import annotations
import json
import os
import subprocess
import sys
import time
import psycopg

W = os.path.expanduser("~/bench/wt-review-roles3-srv")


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


def bench(fn, reps=3):
    ts = []
    for _ in range(reps):
        t0 = time.perf_counter()
        fn()
        ts.append((time.perf_counter() - t0) * 1000.0)
    ts.sort()
    return dict(best=ts[0], median=ts[len(ts) // 2], all=ts)


def main():
    binary, port, tag, rows, inserts = (sys.argv[1], int(sys.argv[2]), sys.argv[3],
                                        int(sys.argv[4]), int(sys.argv[5]))
    datadir = W + "/perf/" + tag
    os.makedirs(W + "/perf", exist_ok=True)
    subprocess.run(["rm", "-rf", datadir], check=False)
    csv = W + "/perf/rows.csv"
    if not os.path.exists(csv) or int(os.environ.get("REGEN", "0")):
        with open(csv, "w") as f:
            for i in range(rows):
                f.write("%d\tsym%d\t%.4f\n" % (i, i % 100, (i % 1000) * 0.5))
    srv = subprocess.Popen(
        [binary, "--data-dir", datadir, "--listen", "127.0.0.1:%d" % port,
         "--auth", "trust", "--user", "esuyo"],
        stdout=open(W + "/perf/" + tag + ".log", "w"), stderr=subprocess.STDOUT)
    result = dict(tag=tag, binary=binary, port=port, rows=rows, inserts=inserts)
    try:
        assert wait_up(port), "server did not start"
        c = psycopg.connect(host="127.0.0.1", port=port, user="esuyo",
                            dbname="esuyo", autocommit=True, connect_timeout=5)

        def setup():
            c.execute("DROP TABLE IF EXISTS perf_t")
            c.execute("CREATE TABLE perf_t (a LONG, b SYMBOL, c DOUBLE)")
        setup()

        # load via COPY (setup, not measured)
        t0 = time.perf_counter()
        with c.cursor() as cur:
            with cur.copy("COPY perf_t FROM STDIN") as cp:
                with open(csv) as f:
                    while True:
                        chunk = f.read(1 << 20)
                        if not chunk:
                            break
                        cp.write(chunk)
        result["copy_load_ms"] = (time.perf_counter() - t0) * 1000.0
        result["loaded_rows"] = c.execute("SELECT count(*) FROM perf_t").fetchone()[0]

        agg = "SELECT count(*), sum(a), avg(c), min(c), max(c) FROM perf_t"
        def agg_super():
            return c.execute(agg).fetchone()
        result["agg_superuser_ms"] = bench(agg_super)

        try:
            c.execute("CREATE ROLE perf_r LOGIN")
            c.execute("GRANT SELECT ON perf_t TO perf_r")
            result["role_setup"] = "ok"
        except Exception as e:
            result["role_setup_error"] = str(e)[:200]
        c.close()

        rc = psycopg.connect(host="127.0.0.1", port=port, user="perf_r",
                             dbname="esuyo", autocommit=True, connect_timeout=5)
        def agg_role():
            return rc.execute(agg).fetchone()
        result["agg_role_ms"] = bench(agg_role)
        rc.close()

        # single-row inserts, pipelined to avoid network-roundtrip dominance
        ic = psycopg.connect(host="127.0.0.1", port=port, user="esuyo",
                             dbname="esuyo", autocommit=True, connect_timeout=5)
        ic.execute("DROP TABLE IF EXISTS ins_t")
        ic.execute("CREATE TABLE ins_t (a LONG)")
        t0 = time.perf_counter()
        with ic.pipeline():
            for i in range(inserts):
                ic.execute("INSERT INTO ins_t VALUES (%d)" % i)
        result["inserts_ms"] = (time.perf_counter() - t0) * 1000.0
        result["inserts_per_sec"] = inserts / (result["inserts_ms"] / 1000.0)
        ic.close()
    finally:
        srv.terminate()
        try:
            srv.wait(timeout=10)
        except subprocess.TimeoutExpired:
            srv.kill()
            srv.wait()

    with open(W + "/perf/" + tag + ".json", "w") as f:
        json.dump(result, f, indent=1)
    print(json.dumps(result, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
