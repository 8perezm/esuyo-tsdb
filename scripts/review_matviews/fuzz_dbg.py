#!/usr/bin/env python3
import sys, os, random, time
sys.path.insert(0, os.path.dirname(__file__))
from lib import Server, q, try_sql, rows_sorted

def main():
    seed = int(sys.argv[1]) if len(sys.argv) > 1 else 20261215
    steps = int(sys.argv[2]) if len(sys.argv) > 2 else 3000
    rng = random.Random(seed)
    s = Server(f"fuzzdbg{seed}_{os.getpid()}")
    try:
        c = s.conn()
        q(c, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        Q1 = "SELECT ts, sym, SUM(qty) AS s, COUNT(*) AS c, AVG(px) AS a, MIN(px) AS mn, MAX(px) AS mx FROM t SAMPLE BY 1h"
        q(c, f"CREATE MATERIALIZED VIEW mv1 AS {Q1}")
        syms = ["AAA", "BBB", "CCC", None, "DDDD"]
        dates = ["2026-12-10", "2026-12-11", "2026-12-12", "2026-12-31", "2027-01-01", "2026-02-28"]
        total_rows = 0
        ops = []
        for step in range(steps):
            r = rng.random()
            opdesc = None
            if r < 0.30 or total_rows == 0:
                k = rng.randint(1, 20)
                rows = []
                for _ in range(k):
                    d = rng.choice(dates); h = rng.randint(0,23); mi = rng.randint(0,59); se = rng.randint(0,59)
                    sym = rng.choice(syms); px = round(rng.uniform(-100, 1000), 2)
                    qty = rng.choice([-5, -1, 0, 1, 2, 7, 100, None])
                    ts = f"{d} {h:02d}:{mi:02d}:{se:02d}"
                    vals = "('" + ts + "'," + ("NULL" if sym is None else f"'{sym}'") + f",{px}," + ("NULL" if qty is None else str(qty)) + ")"
                    rows.append(vals)
                stmt = "INSERT INTO t (ts, sym, px, qty) VALUES " + ",".join(rows)
                ok, res = try_sql(c, stmt)
                if ok: total_rows += k; opdesc = stmt
            elif r < 0.40:
                sym = rng.choice(["AAA","BBB","CCC"])
                k = rng.randint(-3,5)
                stmt = f"UPDATE t SET qty = COALESCE(qty,0) + {k} WHERE sym = '{sym}'"
                ok, res = try_sql(c, stmt)
                if ok: opdesc = stmt
            elif r < 0.48:
                if total_rows > 20:
                    sym = rng.choice(["AAA","BBB","CCC"]); v = rng.choice([1,2,7])
                    stmt = f"DELETE FROM t WHERE sym = '{sym}' AND qty = {v}"
                    ok, res = try_sql(c, stmt)
                    if ok: opdesc = stmt
            elif r < 0.49:
                ok, res = try_sql(c, "TRUNCATE t")
                if ok: total_rows = 0; opdesc = "TRUNCATE t"
            elif r < 0.70:
                ok1, e1 = try_sql(c, "REFRESH MATERIALIZED VIEW mv1")
                opdesc = "REFRESH mv1"
                if ok1:
                    live = rows_sorted(c, Q1); mv = rows_sorted(c, "SELECT * FROM mv1")
                    if live != mv:
                        print(f"DIVERGED step={step}", flush=True)
                        print("last ops:", flush=True)
                        for o in ops[-12:]: print("  ", o[:300], flush=True)
                        s_live = set(live); s_mv = set(mv)
                        print("only live:", sorted(s_live - s_mv, key=str)[:10], flush=True)
                        print("only mv:", sorted(s_mv - s_live, key=str)[:10], flush=True)
                        # inspect source rows for diff buckets
                        for rec in sorted(s_mv - s_live, key=str)[:5]:
                            bucket = rec[0]
                            print("  bucket", bucket, "live src rows:", try_sql(c, f"SELECT ts, sym, px, qty FROM t WHERE ts >= '{bucket}' AND ts < '{bucket}' + INTERVAL '1 hour' ORDER BY sym, ts"), flush=True)
                        break
            else:
                opdesc = "read"
            if opdesc: ops.append(f"step {step}: {opdesc}")
        else:
            print("no divergence", flush=True)
    finally:
        s.stop()

if __name__ == "__main__":
    main()
