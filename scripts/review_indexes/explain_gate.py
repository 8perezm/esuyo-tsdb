#!/usr/bin/env python3
"""Check EXPLAIN's claimed index use against actual execution (idx_scan)."""
import argparse
import sys

from lib import Server, q, one, accept, WORK, wait_index_ready, explain

V = []


def check(name, cond, detail=""):
    print(("[PASS] " if cond else "[FAIL] ") + name + " " + detail, flush=True)
    if not cond:
        V.append(f"{name}: {detail}")


def scan_count(c, name):
    for n, s in q(c, "SELECT indexrelname, idx_scan FROM pg_stat_user_indexes"):
        if n == name:
            return int(s or 0)
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=None)
    args = ap.parse_args()
    srv = Server("explain", port=args.port).wait_ready()
    c = srv.conn()
    rep = (WORK / "explain-report.log").open("w")

    def note(s):
        rep.write(s + "\n")
        rep.flush()

    try:
        accept(c, "CREATE TABLE t (a LONG, v LONG)")
        # 100 rows: a=1 x50 (50%), a=2 x1 (1%), a=3 x5 (5%).
        rows = [f"({1 if i < 50 else 2 if i == 50 else 3 if i < 56 else 10+i}, {i})"
                for i in range(100)]
        accept(c, "INSERT INTO t VALUES " + ",".join(rows))
        accept(c, "CREATE INDEX ix_a ON t (a)")
        wait_index_ready(c, "SELECT v FROM t WHERE a = 1", "ix_a")

        for pred in ["a = 1", "a = 2", "a IN (1, 2, 3)", "a >= 1", "a = 999"]:
            sql = f"SELECT v FROM t WHERE {pred}"
            plan = explain(c, sql)
            before = scan_count(c, "ix_a")
            got = q(c, sql)
            after = scan_count(c, "ix_a")
            note(f"[{pred}] plan={plan!r}\n  idx_scan {before}->{after} rows={len(got)}")
            claims = "Index Scan using ix_a" in plan
            used = (after or 0) > (before or 0)
            check(f"honesty [{pred}]", (not claims) or used,
                  f"claims={claims} used={used} plan={plan[:160]!r}")

        # After DROP INDEX EXPLAIN must not claim an index.
        accept(c, "DROP INDEX ix_a")
        plan = explain(c, "SELECT v FROM t WHERE a = 1")
        check("no claim after drop", "Index Scan" not in plan, repr(plan))

        # Two indexes: EXPLAIN must name the index execution uses.
        accept(c, "CREATE INDEX ix_a2 ON t (a)")
        accept(c, "CREATE INDEX ix_v2 ON t (v)")
        wait_index_ready(c, "SELECT a FROM t WHERE v = 7", "ix_v2")
        wait_index_ready(c, "SELECT v FROM t WHERE a = 66", "ix_a2")
        sql2 = "SELECT a FROM t WHERE a = 1 AND v = 7"
        plan2 = explain(c, sql2)
        before = scan_count(c, "ix_a2"), scan_count(c, "ix_v2")
        q(c, sql2)
        after = scan_count(c, "ix_a2"), scan_count(c, "ix_v2")
        note(f"multi-index plan={plan2!r} counts {before}->{after}")
        claimed = None
        for name in ("ix_a2", "ix_v2"):
            if f"Index Scan using {name}" in plan2:
                claimed = name
                break
        used = [n for n, b, a in [("ix_a2", before[0], after[0]),
                                  ("ix_v2", before[1], after[1])] if a > b]
        check("multi-index EXPLAIN names used index", claimed in used,
              f"claimed={claimed} used={used} plan={plan2[:200]!r}")

        # While building, EXPLAIN must not claim a ready scan.
        accept(c, "CREATE INDEX ix_big ON t (v)")
        plan = explain(c, "SELECT a FROM t WHERE v = 1")
        note("building plan: " + repr(plan))
        check("building note present", ("building" in plan) or ("ready" in plan), repr(plan))
    except Exception as ex:
        import traceback
        tb = traceback.format_exc()
        V.append("exception: " + tb[-600:])
        note(tb)
        print(tb, flush=True)
    finally:
        rep.close()
        c.close()
        srv.stop()
    print(f"violations={len(V)}", flush=True)
    for v in V:
        print("  -", v, flush=True)
    return 1 if V else 0


if __name__ == "__main__":
    sys.exit(main())
