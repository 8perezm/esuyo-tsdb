#!/usr/bin/env python3
"""RETURNS TABLE UDF at call time: superuser-owned function reading
t11.b; callers none11 (no grants) and sel11 (SELECT(a) only) must be
denied at call time on both engines if ES enforces caller rights."""
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util6 import *

PW = 'Role7!Passw0rd1'
R = Res()
pg, es = pgconn(), esconn()
for c in (pg, es):
    run(c, "DROP TABLE IF EXISTS t11 CASCADE")
    run(c, "DROP FUNCTION IF EXISTS fu11() CASCADE")
    run(c, "CREATE TABLE t11 (a int, b text)")
    run(c, "INSERT INTO t11 VALUES (1,'x'),(2,'y')")
    for r in ("none11", "sel11"):
        run(c, f"DROP ROLE IF EXISTS {r}")
        run(c, f"CREATE ROLE {r} LOGIN PASSWORD '{PW}'")
    run(c, "GRANT SELECT (a) ON t11 TO sel11")
    print("create fu11:", run(c, "CREATE FUNCTION fu11() RETURNS TABLE (b text) "
                                 "AS $$ SELECT b FROM t11 $$ LANGUAGE sql"))

def probe(label, actor, sql):
    pc = pgconn(user=actor, pw=PW); ec = esconn(user=actor, pw=PW)
    try:
        p = run(pc, sql); e = run(ec, sql)
        R.add("probe11", label, p, e, note=sql[:200])
    finally:
        pc.close(); ec.close()

probe("call_none11", "none11", "SELECT * FROM fu11()")
probe("call_sel11", "sel11", "SELECT * FROM fu11()")
R.info("probe11", "call_super_raw",
       f"PG={run(pgconn(), 'SELECT * FROM fu11()')} ES={run(esconn(), 'SELECT * FROM fu11()')}")
R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "probe11.json"))
