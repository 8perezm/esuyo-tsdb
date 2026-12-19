#!/usr/bin/env python3
"""Minimal repros: aggregate-COMPUTED NaN vs relation-escaped NaN.
Usage: repro3.py <pg_port> <es_port>
"""
import sys, psycopg
PGP, ESP = int(sys.argv[1]), int(sys.argv[2])
pg = psycopg.connect(f"host=127.0.0.1 port={PGP} user=miguel dbname=postgres", autocommit=True)
es = psycopg.connect(f"host=127.0.0.1 port={ESP} user=esuyo dbname=esuyo", autocommit=True)
pgc, esc = pg.cursor(), es.cursor()
pgc.execute("SET timezone='UTC'")
QUERIES = [
 ("plain_avg_infninf", "SELECT avg(x) FROM (VALUES ('Infinity'::float8),('-Infinity'::float8)) v(x)"),
 ("subq_avg_infninf", "SELECT d FROM (SELECT avg(x) AS d FROM (VALUES ('Infinity'::float8),('-Infinity'::float8)) v(x)) q"),
 ("plain_sum_avg_infninf", "SELECT sum(x), avg(x) FROM (VALUES ('Infinity'::float8),('-Infinity'::float8)) v(x)"),
 ("win_avg_infninf", "SELECT id, avg(x) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS a FROM (VALUES (1,'Infinity'::float8),(2,'-Infinity'::float8)) v(id,x) ORDER BY id"),
 ("win_avg_infninf_full", "SELECT id, avg(x) OVER () AS a FROM (VALUES (1,'Infinity'::float8),(2,'-Infinity'::float8)) v(id,x) ORDER BY id"),
 ("win_avg_inf_then_ninf", "SELECT id, avg(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS a FROM (VALUES (1,'Infinity'::float8),(2,'-Infinity'::float8),(3,1.0::float8)) v(id,x) ORDER BY id"),
 ("agg_in_table", "SELECT avg(f8) FROM (VALUES ('Infinity'::float8),('-Infinity'::float8)) v(f8)"),
 ("stddev_infninf", "SELECT stddev_samp(x) FROM (VALUES ('Infinity'::float8),('-Infinity'::float8)) v(x)"),
 ("var_infninf", "SELECT var_samp(x) FROM (VALUES ('Infinity'::float8),('-Infinity'::float8)) v(x)"),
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
for name,sql in QUERIES:
    p=run(pgc,sql); e=run(esc,sql)
    print(f"{name}: PG={p} ES={e} {'MATCH' if p==e else 'DIFF'}",flush=True)
pg.close(); es.close()
