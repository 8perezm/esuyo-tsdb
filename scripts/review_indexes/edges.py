#!/usr/bin/env python3
"""Float NaN/-0.0 differential and refusal of unsupported index modifiers."""
import argparse
import sys

from lib import (Server, q, one, try_sql, accept, sorted_rows, explain,
                 wait_index_ready)

V = []


def check(name, cond, detail=""):
    print(("[PASS] " if cond else "[FAIL] ") + name + " " + detail, flush=True)
    if not cond:
        V.append(f"{name}: {detail}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=None)
    args = ap.parse_args()
    srv = Server("edges", port=args.port,
                 extra_args=["--query-memory-limit-bytes", "4000000"]).wait_ready()
    c = srv.conn()

    def fresh(t):
        accept(c, f"DROP TABLE IF EXISTS {t}")
        accept(c, f"CREATE TABLE {t} (a DOUBLE, v LONG)")

    try:
        # Float edge differential: indexed twin vs plain twin.
        vals = [0.0, -0.0, 1.0, -1.0, 2.5, 1e12, None]
        rows = [(v, i) for i, v in enumerate(vals)]
        rows += [("'NaN'", 100), ("'NaN'", 101)]
        for t in ("fi", "fn"):
            fresh(t)
            for val, v in rows:
                lit = "NULL" if val is None else (str(val) if not isinstance(val, str) else val)
                accept(c, f"INSERT INTO {t} VALUES ({lit}, {v})")
        accept(c, "CREATE INDEX ix_f ON fi (a)")
        wait_index_ready(c, "SELECT v FROM fi WHERE a = 0.0", "ix_f")
        for pred in ["a = 0.0", "a = -0.0", "a = 1.0", "a = 'NaN'",
                     "a >= 0.0", "a < 0.0", "a BETWEEN -1.0 AND 2.5",
                     "a IN (0.0, -0.0, 1.0)", "a IS NULL", "a > 1e11"]:
            ri = sorted_rows(q(c, f"SELECT v FROM fi WHERE {pred}"))
            rn = sorted_rows(q(c, f"SELECT v FROM fn WHERE {pred}"))
            check(f"float diff [{pred}]", ri == rn, f"idx={ri} plain={rn}")

        # Unsupported modifiers must be refused, not silently ignored.
        fresh("m")
        accept(c, "INSERT INTO m VALUES (1, 10), (2, 20)")
        unsupported = [
            ("partial", "CREATE INDEX p_idx ON m (a) WHERE a > 0"),
            ("expression", "CREATE INDEX e_idx ON m (a + 1)"),
            ("include", "CREATE INDEX in_idx ON m (a) INCLUDE (v)"),
            ("concurrently", "CREATE INDEX CONCURRENTLY c_idx ON m (a)"),
            ("nulls not distinct", "CREATE UNIQUE INDEX nd_idx ON m (a) NULLS NOT DISTINCT"),
            ("using hash", "CREATE INDEX h_idx ON m USING hash (a)"),
        ]
        for name, sql in unsupported:
            ok, res = try_sql(c, sql)
            names = [r[0] for r in q(c, "SELECT indexname FROM pg_indexes WHERE tablename='m'")]
            check(f"refuse {name}", (not ok) and names == [],
                  f"ok={ok} err={res!r} names={names}")

        # Large IN-list under a tight query-memory budget: must fail cleanly
        # or succeed, never crash/hang.
        fresh("big")
        accept(c, "INSERT INTO big VALUES " + ",".join(f"({i},{i})" for i in range(5000)))
        accept(c, "CREATE INDEX big_ix ON big (a)")
        big_in = ",".join(str(i) for i in range(3000))
        ok, res = try_sql(c, f"SELECT v FROM big WHERE a IN ({big_in})")
        check("big IN under memory limit", ok or (res.code == "53200"), repr(res)[:200])
        check("server alive after big IN", one(c, "SELECT 1") == 1)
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
