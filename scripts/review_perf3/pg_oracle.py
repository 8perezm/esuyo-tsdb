#!/usr/bin/env python3
"""PostgreSQL oracle spot-checks for semantics Esuyo was compared against."""
import psycopg, sys
port = int(sys.argv[1]) if len(sys.argv) > 1 else 19283
c = psycopg.connect(f"host=127.0.0.1 port={port} user=postgres dbname=postgres", autocommit=True)
cur = c.cursor()
def run(label, sql):
    try:
        cur.execute(sql)
        try: r = cur.fetchall()
        except Exception: r = "ok"
        print(f"PG {label}: OK {r}")
    except Exception as e:
        print(f"PG {label}: ERR {getattr(e,'diag',None) and e.diag.sqlstate} {str(e)[:110]}")
run("nan-table", "CREATE TABLE t_nan (a double precision UNIQUE)")
run("nan-1", "INSERT INTO t_nan VALUES ('NaN')")
run("nan-2-dup?", "INSERT INTO t_nan VALUES ('NaN')")
run("negzero-table", "CREATE TABLE t_nz (a double precision UNIQUE)")
run("negzero-1", "INSERT INTO t_nz VALUES (-0.0)")
run("negzero-2-dup?", "INSERT INTO t_nz VALUES (0.0)")
run("uuid-table", "CREATE TABLE t_uu (a uuid UNIQUE)")
run("niluuid-1", "INSERT INTO t_uu VALUES ('00000000-0000-0000-0000-000000000000')")
run("niluuid-2-dup?", "INSERT INTO t_uu VALUES ('00000000-0000-0000-0000-000000000000')")
run("num-table", "CREATE TABLE t_num (a numeric UNIQUE)")
run("num-1", "INSERT INTO t_num VALUES (1.0)")
run("num-2-dup?", "INSERT INTO t_num VALUES (1.00)")
run("oc-table", "CREATE TABLE t_oc (id int PRIMARY KEY, a int, v int)")
run("oc-uq", "CREATE UNIQUE INDEX uq_oc_a ON t_oc (a)")
run("oc-seed", "INSERT INTO t_oc VALUES (1,10,100)")
run("oc-notarget-nothing", "INSERT INTO t_oc VALUES (2,10,200) ON CONFLICT DO NOTHING")
run("oc-target-a-update", "INSERT INTO t_oc VALUES (7,10,999) ON CONFLICT (a) DO UPDATE SET v=EXCLUDED.v RETURNING id,a,v")
cur.execute("SELECT * FROM t_oc ORDER BY id"); print("PG t_oc:", cur.fetchall())
c.close()
