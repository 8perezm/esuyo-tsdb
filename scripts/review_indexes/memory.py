#!/usr/bin/env python3
"""Index queries under a tight esuyo_query_memory_limit (1M-row cardinality)."""
import argparse
import sys
import time

from lib import Server, q, one, try_sql, accept, wait_index_ready

V = []


def check(name, cond, detail=""):
    print(("[PASS] " if cond else "[FAIL] ") + name + " " + detail, flush=True)
    if not cond:
        V.append(f"{name}: {detail}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=None)
    ap.add_argument("--n", type=int, default=1_000_000)
    args = ap.parse_args()
    srv = Server("memory", port=args.port,
                 extra_args=["--query-memory-limit-bytes", "2000000"]).wait_ready()
    c = srv.conn()
    try:
        accept(c, "CREATE TABLE t (a LONG, v LONG)")
        with c.cursor() as cur:
            with cur.copy("COPY t FROM STDIN") as cp:
                for base in range(0, args.n, 200000):
                    cp.write("".join(f"{i%10000}\t{i}\n"
                                     for i in range(base, min(base + 200000, args.n))))
        accept(c, "CREATE INDEX ix_a ON t (a)")
        t0 = time.time()
        wait_index_ready(c, "SELECT v FROM t WHERE a = 7", "ix_a", timeout=90)
        print(f"index ready in {time.time()-t0:.1f}s", flush=True)
        check("index built under memory limit", True)
        # Equality on a high-cardinality value (100 rows of 1M = 0.01%).
        want = 100
        got = one(c, "SELECT count(*) FROM t WHERE a = 7")
        check("indexed equality correct", got == want, f"got={got}")
        # Large IN list and GROUP BY under the 2 MB budget.
        for label, sql in [
            ("IN-list", "SELECT count(*) FROM t WHERE a IN (" +
             ",".join(str(i) for i in range(5000)) + ")"),
            ("GROUP BY", "SELECT a, count(*) FROM t GROUP BY a ORDER BY a LIMIT 5"),
            ("ORDER BY", "SELECT v FROM t ORDER BY v LIMIT 10"),
        ]:
            ok, res = try_sql(c, sql)
            check(f"{label} clean", ok or (not ok and res.code == "53200"),
                  repr(res)[:120] if not ok else "ok")
            check(f"{label} server alive", one(c, "SELECT 1") == 1)
    except Exception as ex:
        import traceback
        tb = traceback.format_exc()
        V.append("exception: " + tb[-800:])
        print(tb, flush=True)
    finally:
        c.close()
        srv.stop()
    print(f"violations={len(V)}", flush=True)
    for v in V:
        print("  -", v, flush=True)
    return 1 if V else 0


if __name__ == "__main__":
    sys.exit(main())
