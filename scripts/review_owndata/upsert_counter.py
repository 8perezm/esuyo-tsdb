#!/usr/bin/env python3
"""Lost-update / wrong-ON-CONFLICT-result probe for the lock change.

N sessions all do `INSERT ... ON CONFLICT (k) DO UPDATE SET v = v + 1` on the
same key. With correct serialisation the final `v` equals the number of
successful statements. A lost update shows up as v < successes.
"""
import argparse, json, sys, threading
import psycopg

ap = argparse.ArgumentParser()
ap.add_argument("--port", type=int, default=19560)
ap.add_argument("--sessions", type=int, default=16)
ap.add_argument("--iters", type=int, default=30)
ap.add_argument("--table", default="cnt")
ap.add_argument("--cluster", action="store_true")
ap.add_argument("--tag", default="")
a = ap.parse_args()

def cn():
    return psycopg.connect(host="127.0.0.1", port=a.port, user="esuyo",
                           password="esuyo", dbname="esuyo", autocommit=True,
                           connect_timeout=10)

db = cn(); c = db.cursor()
c.execute(f"DROP TABLE IF EXISTS {a.table}")
ddl = (f"CREATE TABLE {a.table} (ts TIMESTAMP, sym SYMBOL, k LONG, v LONG, "
       f"PRIMARY KEY (k))")
if a.cluster:
    ddl += " CLUSTER BY (sym)"
c.execute(ddl)
c.execute(f"INSERT INTO {a.table} VALUES ('2026-01-05 09:00:00','A',1,0)")
db.close()

ok = [0] * a.sessions
def worker(i):
    conn = cn(); cur = conn.cursor()
    try:
        for _ in range(a.iters):
            cur.execute(
                f"INSERT INTO {a.table} VALUES ('2026-01-05 09:00:00','A',1,1) "
                f"ON CONFLICT (k) DO UPDATE SET v = {a.table}.v + 1")
            ok[i] += 1
    finally:
        conn.close()

ts = [threading.Thread(target=worker, args=(i,)) for i in range(a.sessions)]
for t in ts: t.start()
for t in ts: t.join(timeout=180)

db = cn(); c = db.cursor()
c.execute(f"SELECT v FROM {a.table} WHERE k = 1")
v = c.fetchone()[0]
c.execute(f"SELECT COUNT(*), COUNT(DISTINCT k) FROM {a.table}")
tot, dist = c.fetchone()
db.close()
exp = sum(ok)
res = {"tag": a.tag, "port": a.port, "cluster": a.cluster,
       "sessions": a.sessions, "iters": a.iters, "successes": exp,
       "final_v": v, "rows": tot, "distinct": dist,
       "ok": (v == exp and tot == dist == 1)}
print("RESULT " + json.dumps(res, sort_keys=True))
sys.exit(0 if res["ok"] else 1)
