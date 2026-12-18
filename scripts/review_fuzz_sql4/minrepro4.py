#!/usr/bin/env python3
"""Minimal repros for each F-1-matrix mismatch class, run against two esuyo
binaries (given as ports) and PG. Usage: minrepro4.py <es-port> <tag>"""
import sys, json
import psycopg

PORT = int(sys.argv[1])
TAG = sys.argv[2]
PG = psycopg.connect("host=127.0.0.1 port=20210 dbname=postgres user=miguel", autocommit=True)
ES = psycopg.connect(f"host=127.0.0.1 port={PORT} dbname=esuyo user=esuyo", autocommit=True)
pc, ec = PG.cursor(), ES.cursor()

DDL = [
    "DROP TABLE IF EXISTS r",
    "CREATE TABLE r(id int, k int, o float8, v float8)",
    "INSERT INTO r VALUES (1,1,1.0,1.0),(2,1,2.0,'Infinity'),"
    "(3,1,3.0,'-Infinity'),(4,1,4.0,9.0),(5,1,5.0,-9.0)",
]
for c in (pc, ec):
    for s in DDL: c.execute(s)

Q = [
  ("finite_groups", "SELECT id, avg(v) OVER (ORDER BY o GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM r ORDER BY id"),
  ("finite_range", "SELECT id, sum(v) OVER (ORDER BY o RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM r ORDER BY id"),
  ("null_exclude_cur", "SELECT id, max(v) OVER (ORDER BY o ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) FROM r ORDER BY id"),
  ("null_exclude_grp", "SELECT id, first_value(v) OVER (ORDER BY o GROUPS BETWEEN CURRENT ROW AND 2 FOLLOWING EXCLUDE GROUP) FROM r ORDER BY id"),
  ("inf_order", "SELECT id, max(v) OVER (ORDER BY o ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM r ORDER BY id"),
  ("nan_sum", "SELECT id, sum(v) OVER (ORDER BY o ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM r ORDER BY id"),
  ("unsupported_corr", "SELECT id, corr(v,o) OVER (ORDER BY o ROWS 2 PRECEDING) FROM r ORDER BY id"),
  ("numeric_range", "SELECT id, count(*) OVER (ORDER BY o RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM r ORDER BY id"),
]
out = {"tag": TAG, "queries": []}
def go(cur, sql):
    try:
        cur.execute(sql); return ("ok", cur.fetchall())
    except Exception as e:
        return ("err", str(e).split("\n")[0][:140])
for name, sql in Q:
    p, e = go(pc, sql), go(ec, sql)
    same = p[0] == e[0] and (p[1] == e[1] if p[0] == "ok" else True)
    out["queries"].append({"name": name, "sql": sql, "same": same, "pg": p, "es": e})
    print(f"{TAG} {name:20s} {'OK' if same else 'DIFF'} PG={str(p)[:130]} ES={str(e)[:130]}", flush=True)
json.dump(out, open(f"/home/miguel/bench/wt-review-fuzz-sql4-srv/minrepro_{TAG}.json", "w"), indent=1, default=str)
