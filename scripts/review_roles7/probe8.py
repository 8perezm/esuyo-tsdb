#!/usr/bin/env python3
"""Roles7 STEP 3b follow-ups:
1) restricted INSERT vs generated-column/CHECK expression columns
   (does granting SELECT(b) unblock? do CHECK violations surface?);
2) UDF-at-call-time with an ES-supported scalar body shape;
3) ins7 SELECT(a,g) visibility recheck on a fresh connection."""
import sys, os, json
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util6 import *

PW = 'Role7!Passw0rd1'
R = Res()
pg, es = pgconn(), esconn()

for c in (pg, es):
    run(c, "DROP TABLE IF EXISTS t8 CASCADE")
    run(c, "DROP FUNCTION IF EXISTS fu8() CASCADE")
    run(c, "CREATE TABLE t8 (a int, b text, g int GENERATED ALWAYS AS (a + 1) STORED, "
           "CONSTRAINT t8_a_pos CHECK (a > 0), CONSTRAINT t8_b_len CHECK (length(b) > 0))")
    run(c, "INSERT INTO t8 (a, b) VALUES (1,'x'),(2,'y')")
    run(c, "DROP ROLE IF EXISTS ins8"); run(c, "DROP ROLE IF EXISTS none8")
    run(c, f"CREATE ROLE ins8 LOGIN PASSWORD '{PW}'")
    run(c, f"CREATE ROLE none8 LOGIN PASSWORD '{PW}'")
    run(c, "GRANT INSERT ON t8 TO ins8")
    run(c, "GRANT SELECT (a, g) ON t8 TO ins8")

def probe(label, actor, sql):
    pc = pgconn(user=actor, pw=PW); ec = esconn(user=actor, pw=PW)
    try:
        p = run(pc, sql); e = run(ec, sql)
        R.add("probe8", label, p, e, note=sql[:200])
    finally:
        pc.close(); ec.close()

# 1) inserts as ins8 (no SELECT(b)); then grant SELECT(b) and retry
probe("ins_valid_noSelB", "ins8", "INSERT INTO t8 (a, b) VALUES (5, 'q')")
probe("ins_checkA_noSelB", "ins8", "INSERT INTO t8 (a, b) VALUES (-1, 'q')")
probe("sel_ag_ins8", "ins8", "SELECT a, g FROM t8 ORDER BY a")
for c in (pg, es):
    run(c, "GRANT SELECT (b) ON t8 TO ins8")
probe("ins_valid_SelB", "ins8", "INSERT INTO t8 (a, b) VALUES (5, 'q')")
probe("ins_checkA_SelB", "ins8", "INSERT INTO t8 (a, b) VALUES (-1, 'q')")
probe("ins_checkB_SelB", "ins8", "INSERT INTO t8 (a, b) VALUES (7, '')")
probe("ins_explicitG_SelB", "ins8", "INSERT INTO t8 (a, b, g) VALUES (6, 'q', 99)")
probe("sel_ag_after_ins8", "ins8", "SELECT a, g FROM t8 WHERE a = 5")

# 2) UDF call-time with supported scalar shape (no LIMIT)
for c in (pg, es):
    run(c, "DROP FUNCTION IF EXISTS fu8() CASCADE")
    print("create fu8:", run(c, "CREATE FUNCTION fu8() RETURNS text AS $$ SELECT b FROM t8 $$ LANGUAGE sql"))
probe("udf_call_none8", "none8", "SELECT fu8()")
probe("udf_call_ins8", "ins8", "SELECT fu8()")
R.info("probe8", "udf_call_super_raw",
       f"PG={run(pgconn(), 'SELECT fu8()')} ES={run(esconn(), 'SELECT fu8()')}")

R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "probe8.json"))
