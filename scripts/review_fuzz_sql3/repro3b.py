#!/usr/bin/env python3
"""Faithful repro of campaign window nan->NULL using a TABLE + PARTITION BY."""
import sys, psycopg
PGP, ESP = int(sys.argv[1]), int(sys.argv[2])
pg = psycopg.connect(f"host=127.0.0.1 port={PGP} user=miguel dbname=postgres", autocommit=True)
es = psycopg.connect(f"host=127.0.0.1 port={ESP} user=esuyo dbname=esuyo", autocommit=True)
pgc, esc = pg.cursor(), es.cursor()
pgc.execute("SET timezone='UTC'")
SETUP = [
 "DROP TABLE IF EXISTS t",
 "CREATE TABLE t(id int, b int, ts timestamp, f8 DOUBLE PRECISION)",
 "INSERT INTO t VALUES (1,1,'2024-01-01','Infinity'::float8),(2,1,'2024-01-02','-Infinity'::float8),(3,1,'2024-01-03',1.0),(4,1,'2024-01-04',2.0),(5,2,'2024-01-01','Infinity'::float8),(6,2,'2024-01-02','-Infinity'::float8)",
]
Q = [
 ("partition_win", "SELECT id, avg(f8) OVER (PARTITION BY b ORDER BY ts,id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS a FROM t ORDER BY id"),
 ("no_partition_win", "SELECT id, avg(f8) OVER (ORDER BY ts,id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS a FROM t ORDER BY id"),
 ("groups_win", "SELECT id, avg(f8) OVER (PARTITION BY b ORDER BY ts,id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) AS a FROM t ORDER BY id"),
 ("mavg_win", "SELECT id, mavg(f8,2) OVER (ORDER BY id) AS a FROM t ORDER BY id"),
 ("plain_avg", "SELECT avg(f8) FROM t"),
 ("plain_avg_b", "SELECT b, avg(f8) FROM t GROUP BY b ORDER BY b"),
 ("subq_avg", "SELECT id, d FROM (SELECT id, avg(f8) OVER (PARTITION BY b ORDER BY ts,id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS d FROM t) q ORDER BY id"),
]
def run(cur,sql):
    try:
        cur.execute(sql)
        return ("ok",[tuple(r) for r in cur.fetchall()])
    except BaseException as e:
        st=getattr(e,"sqlstate",None)
        try: st=e.diag.sqlstate
        except Exception: pass
        return ("err",st,str(e).splitlines()[0][:120])
def fmt(r):
    if r[0]=="err": return r
    return ("ok",tuple(("NaN" if isinstance(v,float) and v!=v else v) for row in r[1] for v in [row]))
for s in SETUP:
    run(pgc,s); run(esc,s)
for name,sql in Q:
    p=run(pgc,sql); e=run(esc,sql)
    print(f"{name}: PG={fmt(p)} ES={fmt(e)}",flush=True)
pg.close(); es.close()
