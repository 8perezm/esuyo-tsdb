#!/usr/bin/env python3
"""Explicit round-3 F-1 repro: computed NaN in a 2-key table window."""
import sys, psycopg
port = int(sys.argv[1])
pg = psycopg.connect("host=127.0.0.1 port=20210 dbname=postgres user=miguel", autocommit=True)
es = psycopg.connect(f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo", autocommit=True)
ddl = [
    "DROP TABLE IF EXISTS t",
    "CREATE TABLE t(id int, b int, ts timestamp, f8 double precision)",
    "INSERT INTO t VALUES (1,1,'2024-01-01','Infinity'),(2,1,'2024-01-02','-Infinity'),"
    "(3,1,'2024-01-03',1.0),(4,1,'2024-01-04',2.0)",
]
for c in (pg.cursor(), es.cursor()):
    for s in ddl: c.execute(s)
queries = [
  ("round3-F1", "SELECT id, avg(f8) OVER (ORDER BY ts,id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) a FROM t ORDER BY id"),
  ("groups", "SELECT id, avg(f8) OVER (ORDER BY ts,id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) a FROM t ORDER BY id"),
  ("part2key", "SELECT id, avg(f8) OVER (PARTITION BY b ORDER BY ts,id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) a FROM t ORDER BY id"),
  ("exclude", "SELECT id, avg(f8) OVER (ORDER BY ts,id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) a FROM t ORDER BY id"),
  ("mavg-ext", "SELECT id, mavg(f8,2) OVER w FROM t WINDOW w AS (ORDER BY id) ORDER BY id"),
]
for name, q in queries:
    row = {}
    for who, conn in (("PG", pg), ("ES", es)):
        try:
            cur = conn.cursor()
            cur.execute(q); row[who] = cur.fetchall()
        except Exception as e:
            row[who] = "ERR " + str(e).split("\n")[0][:100]
    print(name, "SAME" if row["PG"] == row["ES"] else "DIFF", "PG=", row["PG"], "ES=", row["ES"], flush=True)
