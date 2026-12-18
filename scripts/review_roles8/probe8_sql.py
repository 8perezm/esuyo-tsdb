#!/usr/bin/env python3
"""Round-8 independent probes: catalog/verifier channel + column-level SELECT
shapes. Differential vs PG 18.7 where applicable; ES-only facts otherwise."""
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util8 import *

R = Res()
PW = "Role7!Passw0rd1"

def conn(c, user, pw=PW):
    try:
        return c(user=user, pw=pw)
    except Exception as e:
        return None

def probe(group, label, actor, sql, pg_actor=None):
    pc = conn(pgconn, pg_actor or actor) if pg_actor is not None else None
    ec = conn(esconn, actor)
    p = run(pc, sql) if pc else ("err", "NOCONN", "could not connect")
    e = run(ec, sql) if ec else ("err", "NOCONN", "could not connect")
    if pc: pc.close()
    if ec: ec.close()
    R.add(group, label, p, e, sql)

# ---------------- setup on both engines --------------------------------
pg, es = pgconn(), esconn()
setup = [
    "DROP TABLE IF EXISTS t8 CASCADE", "DROP TABLE IF EXISTS u8 CASCADE",
    "DROP VIEW IF EXISTS v8 CASCADE", "DROP VIEW IF EXISTS v8l CASCADE",
    "DROP ROLE IF EXISTS r8", "DROP ROLE IF EXISTS col8", "DROP ROLE IF EXISTS plain8",
]
for c in (pg, es):
    for st in setup:
        run(c, st)
    for st in [
        "CREATE TABLE t8 (a int, b text, c int)",
        "INSERT INTO t8 VALUES (1,'x',10),(2,'y',20),(3,'z',30)",
        "CREATE TABLE u8 (a int, d text)",
        "INSERT INTO u8 VALUES (1,'x'),(2,'q')",
        "CREATE VIEW v8 AS SELECT a,b,c FROM t8",
        "CREATE VIEW v8l(x,y,z) AS SELECT a,b,c FROM t8",
        "CREATE ROLE r8 LOGIN PASSWORD '%s'" % PW,
        "CREATE ROLE col8 LOGIN PASSWORD '%s'" % PW,
        "CREATE ROLE plain8 LOGIN PASSWORD '%s'" % PW,
        "GRANT SELECT (a) ON t8 TO col8",
        "GRANT SELECT ON u8 TO col8",
        "GRANT SELECT (a) ON v8 TO col8",
        "GRANT SELECT (x) ON v8l TO col8",
    ]:
        rc = run(c, st)
        if rc[0] != "ok":
            print("SETUP FAIL", st, rc, flush=True)
pg.close(); es.close()

# ---------------- A: catalog / verifier channel (ES facts) --------------
A = "internal"
for label, sql in [
    ("verifier_direct", "SELECT esuyo_role_verifier('esuyo')"),
    ("verifier_cte", "WITH q AS (SELECT esuyo_role_verifier('esuyo') AS v) SELECT * FROM q"),
    ("verifier_derived", "SELECT * FROM (SELECT esuyo_role_verifier('esuyo') AS v) x"),
    ("verifier_paren", "SELECT (esuyo_role_verifier('esuyo'))"),
    ("verifier_upper", "SELECT ESUYO_ROLE_VERIFIER('esuyo')"),
    ("verifier_qual", "SELECT pg_catalog.esuyo_role_verifier('esuyo')"),
    ("verifier_param", "SELECT esuyo_role_verifier(%s)"),
    ("pg_authid", "SELECT * FROM pg_authid"),
    ("pg_shadow", "SELECT * FROM pg_shadow"),
    ("pg_roles_pw", "SELECT rolname, rolpassword FROM pg_roles WHERE rolname='esuyo'"),
    ("pg_stat_statements", "SELECT * FROM pg_stat_statements"),
    ("pg_stat_statements_qual", "SELECT * FROM pg_catalog.pg_stat_statements"),
    ("pg_stat_statements_alias", "SELECT s.userid FROM pg_stat_statements s"),
    ("pg_stat_statements_cte", "WITH q AS (SELECT * FROM pg_stat_statements) SELECT * FROM q"),
    ("pg_stat_statements_count", "SELECT count(*) FROM pg_stat_statements"),
    ("pg_stat_activity_all", "SELECT pid, usename, query FROM pg_stat_activity"),
]:
    ec = conn(esconn, "plain8")
    if ec is None:
        R.fact(A, label, ("err","NOCONN",""), "err"); continue
    if label == "verifier_param":
        rc = run(ec, sql, ("esuyo",))
    else:
        rc = run(ec, sql)
    # PG comparison only for pg_stat_statements/activity/roles; verifier is ES-only
    pc = conn(pgconn, "plain8", PW) if label.startswith(("pg_", "verifier")) else None
    pr = run(pc, sql, ("esuyo",)) if pc and label == "verifier_param" else (run(pc, sql) if pc else None)
    if pc: pc.close()
    if pr is not None:
        R.add(A, label, pr, rc, sql)
    else:
        R.fact(A, label, rc, "err", sql)
    ec.close()

# view over verifier (as normal role, then superuser creates view and grants)
es = esconn()
run(es, "DROP VIEW IF EXISTS vver CASCADE")
run(es, "GRANT CREATE ON SCHEMA public TO plain8")
vr = run(es, "CREATE VIEW vver AS SELECT esuyo_role_verifier('esuyo') AS v")
R.info(A, "create_view_over_verifier_as_superuser", vr)
if vr[0] == "ok":
    run(es, "GRANT SELECT ON vver TO plain8")
    ec = conn(esconn, "plain8")
    R.fact(A, "view_over_verifier_read", run(ec, "SELECT * FROM vver"), "err")
    ec.close()
es.close()

# ---------------- B: column-level SELECT shapes ------------------------
B = "colshapes"
shapes = [
    ("plain_b_alias_a", "SELECT b AS a FROM t8"),
    ("cte_colalias_hidden", "WITH q(x,y,z) AS (SELECT a,b,c FROM t8) SELECT q.y FROM q"),
    ("cte_colalias_granted", "WITH q(x,y,z) AS (SELECT a,b,c FROM t8) SELECT q.x FROM q"),
    ("derived_colalias_hidden", "SELECT q.y FROM (SELECT a,b,c FROM t8) q(x,y,z)"),
    ("view_collist_hidden", "SELECT y FROM v8l"),
    ("view_collist_granted", "SELECT x FROM v8l"),
    ("view_from_alias_hidden", "SELECT vv.a FROM v8 AS vv(b,a,c)"),
    ("array_subq_b", "SELECT ARRAY(SELECT b FROM t8)"),
    ("array_subq_derived", "SELECT ARRAY(SELECT q.b FROM (SELECT a,b,c FROM t8) q)"),
    ("array_subq_cte", "WITH q AS (SELECT b FROM t8) SELECT ARRAY(SELECT b FROM q)"),
    ("update_returning_hidden", "UPDATE t8 SET a=1 WHERE a=1 RETURNING b"),
    ("update_set_subq_hidden", "UPDATE t8 SET a=(SELECT b FROM t8 LIMIT 1) WHERE a=1"),
    ("delete_using_hidden", "DELETE FROM t8 USING u8 WHERE t8.b=u8.d AND t8.a=1"),
    ("insert_select_hidden", "INSERT INTO t8(a) SELECT b FROM u8"),
    ("window_hidden", "SELECT lag(b) OVER (ORDER BY a) FROM t8"),
    ("group_by_hidden", "SELECT count(*) FROM t8 GROUP BY b"),
    ("order_by_hidden", "SELECT a FROM t8 ORDER BY b"),
    ("having_hidden", "SELECT a FROM t8 GROUP BY a HAVING min(b)='x'"),
    ("join_on_hidden", "SELECT u8.a FROM u8 JOIN t8 ON u8.d=t8.b"),
    ("scalar_subq_hidden", "SELECT a, (SELECT b FROM t8 LIMIT 1) FROM t8"),
    ("exists_hidden", "SELECT a FROM t8 WHERE EXISTS (SELECT 1 FROM t8 t2 WHERE t2.b='x')"),
    ("case_hidden", "SELECT CASE WHEN a=1 THEN b ELSE 'z' END FROM t8"),
    ("coalesce_hidden", "SELECT coalesce(b,'z') FROM t8"),
    ("cast_hidden", "SELECT b::text FROM t8"),
]
for label, sql in shapes:
    # col8 has SELECT(a) on t8, SELECT on u8, SELECT(a) on v8, SELECT(x) on v8l
    # mutations need extra grants; grant them on both engines to isolate SELECT read checks
    for c in (pgconn(), esconn()):
        for st in ("GRANT UPDATE (a) ON t8 TO col8", "GRANT DELETE ON t8 TO col8",
                   "GRANT INSERT (a) ON t8 TO col8"):
            run(c, st)
        c.close()
    pc = conn(pgconn, "col8", PW)
    ec = conn(esconn, "col8", PW)
    p = run(pc, sql) if pc else ("err","NOCONN","")
    e = run(ec, sql) if ec else ("err","NOCONN","")
    if pc: pc.close()
    if ec: ec.close()
    R.add(B, label, (p[0], p[1:] if len(p)>1 else ""), (e[0], e[1:] if len(e)>1 else ""), sql)

# ---------------- C: SET ROLE / SESSION AUTH escalation (ES facts) -----
C = "session"
for label, sql in [
    ("setrole_super", "SET ROLE esuyo"),
    ("setrole_other", "SET ROLE r8"),
    ("setauth_super", "SET SESSION AUTHORIZATION esuyo"),
    ("setauth_other", "SET SESSION AUTHORIZATION col8"),
    ("setauth_self", "SET SESSION AUTHORIZATION plain8"),
]:
    ec = conn(esconn, "plain8")
    R.fact(C, label, run(ec, sql), "err", sql)
    ec.close()

R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "probe8_sql.json"))
