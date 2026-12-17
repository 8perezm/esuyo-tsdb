#!/usr/bin/env python3
"""Isolate generated-column/CHECK interaction with restricted roles:
plain table vs CHECK-only vs generated-column table, INSERT-only and
SELECT(a) actors, differential vs PG."""
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util6 import *

PW = 'Role7!Passw0rd1'
R = Res()
pg, es = pgconn(), esconn()

for c in (pg, es):
    for t in ("p9", "c9", "g9"):
        run(c, f"DROP TABLE IF EXISTS {t} CASCADE")
    run(c, "CREATE TABLE p9 (a int, b text)")
    run(c, "CREATE TABLE c9 (a int, b text, CONSTRAINT c9_pos CHECK (a > 0))")
    run(c, "CREATE TABLE g9 (a int, b text, g int GENERATED ALWAYS AS (a + 1) STORED)")
    for t in ("p9", "c9", "g9"):
        run(c, f"INSERT INTO {t} (a, b) VALUES (1,'x'),(2,'y')")
    for r in ("ins9", "sel9"):
        run(c, f"DROP ROLE IF EXISTS {r}")
        run(c, f"CREATE ROLE {r} LOGIN PASSWORD '{PW}'")
    for t in ("p9", "c9", "g9"):
        run(c, f"GRANT INSERT ON {t} TO ins9")
        run(c, f"GRANT SELECT (a) ON {t} TO sel9")

def probe(label, actor, sql):
    pc = pgconn(user=actor, pw=PW); ec = esconn(user=actor, pw=PW)
    try:
        p = run(pc, sql); e = run(ec, sql)
        R.add("probe9", label, p, e, note=sql[:200])
    finally:
        pc.close(); ec.close()

table = {"p9": ("p9", "(a,b)"), "c9": ("c9", "(a,b)"), "g9": ("g9", "(a,b)")}
for t in ("p9", "c9", "g9"):
    probe(f"ins_valid_{t}", "ins9", f"INSERT INTO {t} (a, b) VALUES (5,'q')")
    probe(f"sel_a_{t}", "sel9", f"SELECT a FROM {t} ORDER BY a")
probe("ins_checkviol_c9", "ins9", "INSERT INTO c9 (a, b) VALUES (-1,'q')")
R.info("probe9", "sel_g_g9_super_raw",
       f"PG={run(pgconn(), 'SELECT a, g FROM g9 ORDER BY a')} ES={run(esconn(), 'SELECT a, g FROM g9 ORDER BY a')}")
probe("sel_star_g9_sel9", "sel9", "SELECT * FROM g9")
R.info("probe9", "super_sanity",
       f"ES={run(esconn(), 'SELECT a, g FROM g9 ORDER BY a')}")
R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "probe9.json"))
