#!/usr/bin/env python3
"""R8-2 verification: ARRAY(SELECT ...) privilege collector over every
requested shape (nested/recursive/shadowing/LATERAL/EXISTS/scalar/
UPDATE FROM/INSERT SELECT/RETURNING/views). Differential vs PG 18.7."""
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util9 import *

R = Res()
ES, PG = 22101, 22100
PW9 = "Role9!Passw0rd1"


def ec(user="esuyo", pw="bootpw"):
    return conn(ES, user, pw)


def pc(user="miguel"):
    return conn(PG, user, db="postgres")


# ---- setup both engines ----
es, pg = ec(), pc()
setup = ["DROP TABLE IF EXISTS t9 CASCADE", "DROP TABLE IF EXISTS u9 CASCADE",
         "DROP VIEW IF EXISTS v9 CASCADE", "DROP VIEW IF EXISTS v9l CASCADE",
         "DROP ROLE IF EXISTS col9", "DROP ROLE IF EXISTS none9"]
for c in (es, pg):
    for st in setup:
        run(c, st)
    for st in ["CREATE TABLE t9 (a int, b text, c int)",
               "INSERT INTO t9 VALUES (1,'x',10),(2,'y',20),(3,'z',30)",
               "CREATE TABLE u9 (a int, d text)",
               "INSERT INTO u9 VALUES (1,'x'),(2,'q')",
               "CREATE VIEW v9 AS SELECT a,b,c FROM t9",
               "CREATE VIEW v9l(x,y,z) AS SELECT a,b,c FROM t9",
               "CREATE ROLE col9 LOGIN PASSWORD '%s'" % PW9,
               "CREATE ROLE none9 LOGIN PASSWORD '%s'" % PW9,
               "GRANT SELECT (a) ON t9 TO col9",
               "GRANT SELECT ON u9 TO col9",
               "GRANT SELECT (a) ON v9 TO col9",
               "GRANT SELECT (x) ON v9l TO col9",
               "GRANT UPDATE (a), DELETE, INSERT (a) ON t9 TO col9"]:
        rc = run(c, st)
        if rc[0] != "ok":
            print("SETUP", st, rc, flush=True)
es.close(); pg.close()

# shapes: label, SQL, actor (col9 has a-only; none9 has nothing)
SHAPES = [
    ("direct", "SELECT ARRAY(SELECT b FROM t9)", "col9"),
    ("derived", "SELECT ARRAY(SELECT q.b FROM (SELECT a,b,c FROM t9) q)", "col9"),
    ("cte", "WITH q AS (SELECT b FROM t9) SELECT ARRAY(SELECT b FROM q)", "col9"),
    ("cte_nested", "WITH q1 AS (SELECT b FROM t9), q2 AS (SELECT b FROM q1) SELECT ARRAY(SELECT b FROM q2)", "col9"),
    ("cte_transitive", "WITH q1 AS (SELECT b FROM t9), q2 AS (SELECT b FROM q1) SELECT ARRAY(SELECT b FROM q2)", "col9"),
    ("cte_shadow_pgclass", "WITH pg_class AS (SELECT b FROM t9) SELECT ARRAY(SELECT b FROM pg_class)", "col9"),
    ("recursive", "WITH RECURSIVE q(a) AS (SELECT a FROM t9 UNION ALL SELECT a+1 FROM q WHERE a<5) SELECT ARRAY(SELECT a FROM q)", "none9"),
    ("lateral", "SELECT ARRAY(SELECT x.b FROM (SELECT b FROM t9) x)", "none9"),
    ("exists_hidden", "SELECT ARRAY(SELECT 1 FROM t9 WHERE EXISTS (SELECT 1 FROM t9 t2 WHERE t2.b='x'))", "none9"),
    ("scalar_hidden", "SELECT ARRAY(SELECT (SELECT b FROM t9 LIMIT 1))", "none9"),
    ("union", "SELECT ARRAY(SELECT b FROM t9 UNION SELECT d FROM u9)", "col9"),
    ("where_nested", "SELECT ARRAY(SELECT 1 FROM t9 WHERE b='x')", "col9"),
    ("cte_in_insert", "INSERT INTO t9(a) SELECT (ARRAY(SELECT b FROM t9))[1]::int", "none9"),
    ("update_from", "UPDATE t9 SET a=1 FROM u9 WHERE t9.b=u9.d", "none9"),
    ("returning_hidden", "UPDATE t9 SET a=1 WHERE a=1 RETURNING b", "col9"),
    ("view_hidden", "SELECT ARRAY(SELECT b FROM v9)", "col9"),
    ("view_collist_hidden", "SELECT ARRAY(SELECT y FROM v9l)", "col9"),
]
for label, sql, actor in SHAPES:
    c = ec(actor, PW9)
    e = run(c, sql)
    c.close()
    p = pc(actor)
    pg_r = run(p, sql)
    p.close()
    R.add("array", label, pg_r, e, sql)

# authorized catalog degrade must still work for superuser
c = ec()
r = run(c, "SELECT ARRAY(SELECT relname FROM pg_class LIMIT 2)")
R.fact("array", "superuser_catalog_degrade", r, "ok", "ARRAY(SELECT relname FROM pg_class)")
c.close()

# simple catalog degrade for a non-superuser (no user tables) still works
c = ec("col9", PW9)
r = run(c, "SELECT ARRAY(SELECT relname FROM pg_class LIMIT 2)")
R.fact("array", "col9_catalog_degrade", r, "ok", "ARRAY(SELECT relname FROM pg_class)")
c.close()

R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "probe9_sql.json"))
