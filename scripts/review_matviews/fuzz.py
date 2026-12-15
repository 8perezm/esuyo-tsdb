#!/usr/bin/env python3
import sys, os, random, time
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted

def cmp_mv(c, mv, live_sql, tag, step, state):
    live = rows_sorted(c, live_sql)
    mvrows = rows_sorted(c, f"SELECT * FROM {mv}")
    if live != mvrows:
        print(f"DIVERGED step={step} tag={tag}", flush=True)
        print(" live:", live[:12], flush=True)
        print(" mv  :", mvrows[:12], flush=True)
        print(" state:", state, flush=True)
        return False
    return True

def main():
    seed = int(sys.argv[1]) if len(sys.argv) > 1 else 20261215
    steps = int(sys.argv[2]) if len(sys.argv) > 2 else 3000
    rng = random.Random(seed)
    s = Server(f"fuzz{seed}_{os.getpid()}")
    try:
        c = s.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        Q1 = "SELECT ts, sym, SUM(qty) AS s, COUNT(*) AS c, AVG(px) AS a, MIN(px) AS mn, MAX(px) AS mx FROM t SAMPLE BY 1h"
        Q2 = "SELECT date_trunc('day', ts) AS d, sym, SUM(qty) AS s, COUNT(*) AS c FROM t GROUP BY date_trunc('day', ts), sym"
        q(c, f"CREATE MATERIALIZED VIEW mv1 AS {Q1}")
        q(c, f"CREATE MATERIALIZED VIEW mv2 AS {Q2}")
        syms = ["AAA", "BBB", "CCC", None, "DDDD"]
        dates = ["2026-12-10", "2026-12-11", "2026-12-12", "2026-12-31", "2027-01-01", "2026-02-28"]
        total_rows = 0
        state = {"inserts": 0, "updates": 0, "deletes": 0, "truncates": 0, "refreshes": 0}
        ok_all = True
        for step in range(steps):
            r = rng.random()
            if r < 0.30 or total_rows == 0:
                # insert 1-20 rows across random dates/hours (some old buckets)
                k = rng.randint(1, 20)
                rows = []
                for _ in range(k):
                    d = rng.choice(dates)
                    h = rng.randint(0, 23); mi = rng.randint(0, 59); se = rng.randint(0, 59)
                    sym = rng.choice(syms)
                    px = round(rng.uniform(-100, 1000), 2)
                    qty = rng.choice([-5, -1, 0, 1, 2, 7, 100, None])
                    ts = f"{d} {h:02d}:{mi:02d}:{se:02d}"
                    if sym is None:
                        vals = f"('{ts}',NULL,{px},{ 'NULL' if qty is None else qty})"
                    else:
                        vals = f"('{ts}','{sym}',{px},{ 'NULL' if qty is None else qty})"
                    rows.append(vals)
                stmt = "INSERT INTO t (ts, sym, px, qty) VALUES " + ",".join(rows)
                ok, res = try_sql(c, stmt)
                if ok: total_rows += k; state["inserts"] += 1
                else: print("INSERT ERR", res, flush=True)
            elif r < 0.40:
                # update some rows by symbol/qty; updates should force full refresh
                sym = rng.choice(["AAA", "BBB", "CCC"])
                ok, res = try_sql(c, f"UPDATE t SET qty = COALESCE(qty,0) + {rng.randint(-3,5)} WHERE sym = '{sym}'")
                if ok: state["updates"] += 1
            elif r < 0.48:
                if total_rows > 20:
                    sym = rng.choice(["AAA", "BBB", "CCC"])
                    ok, res = try_sql(c, f"DELETE FROM t WHERE sym = '{sym}' AND qty = {rng.choice([1,2,7])}")
                    if ok: state["deletes"] += 1
            elif r < 0.49:
                ok, res = try_sql(c, "TRUNCATE t")
                if ok: total_rows = 0; state["truncates"] += 1
            elif r < 0.70:
                # refresh both
                ok1, e1 = try_sql(c, "REFRESH MATERIALIZED VIEW mv1")
                state["refreshes"] += 1
                if not ok1:
                    print(f"REFRESH mv1 failed step={step}: {e1}", flush=True); ok_all = False; break
                if not cmp_mv(c, "mv1", Q1, "after refresh mv1", step, state.copy()):
                    ok_all = False; break
                ok2, e2 = try_sql(c, "REFRESH MATERIALIZED VIEW mv2")
                if not ok2:
                    print(f"REFRESH mv2 failed step={step}: {e2}", flush=True); ok_all = False; break
                if not cmp_mv(c, "mv2", Q2, "after refresh mv2", step, state.copy()):
                    ok_all = False; break
            else:
                # reads only: must succeed; content may be stale until next refresh
                ok1, r1 = try_sql(c, "SELECT COUNT(*) FROM mv1")
                ok2, r2 = try_sql(c, "SELECT COUNT(*) FROM mv2")
                if not (ok1 and ok2):
                    print(f"READ failed step={step}: {r1 if not ok1 else r2}", flush=True)
                    ok_all = False; break
        print(f"FUZZ seed={seed} steps={steps} ok={ok_all} state={state} total_inserted={total_rows}", flush=True)
    finally:
        s.stop()

if __name__ == "__main__":
    main()

