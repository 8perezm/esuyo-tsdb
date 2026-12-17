#!/usr/bin/env python3
"""Round-6 targeted attacks on priv_collect + wiring. Differential vs PG 18.7.
Setup identical on both engines; actor connections per role."""
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util6 import *

R = Res()
pg, es = pgconn(), esconn()
S = [
 "DROP TABLE IF EXISTS t6 CASCADE", "DROP TABLE IF EXISTS u6 CASCADE",
 "DROP VIEW IF EXISTS v6 CASCADE", "DROP VIEW IF EXISTS va6 CASCADE",
 "DROP TABLE IF EXISTS g6 CASCADE", "DROP TABLE IF EXISTS ct6 CASCADE",
 "DROP FUNCTION IF EXISTS ff6() CASCADE", "DROP SEQUENCE IF EXISTS sq6 CASCADE",
]
for st in S:
    run(pg, st); run(es, st)
for c in (pg, es):
    run(c, "CREATE TABLE t6 (a int, b text, c int)")
    run(c, "CREATE TABLE u6 (a int, d text)")
    run(c, "INSERT INTO t6 VALUES (1,'x',10),(2,'y',20),(3,'z',30)")
    run(c, "INSERT INTO u6 VALUES (1,'p'),(2,'q')")
    run(c, "CREATE VIEW v6 AS SELECT a, b, c FROM t6")
    run(c, "CREATE VIEW va6 AS SELECT a FROM t6")
    for r in ["sela6","selab6","none6","ins6","upd6","del6","viewa6","viewnone6","combo6","seq6"]:
        run(c, f"DROP ROLE IF EXISTS {r}")
        run(c, f"CREATE ROLE {r} LOGIN PASSWORD 'Role7!Passw0rd1'")
    run(c, "GRANT SELECT (a) ON t6 TO sela6")
    run(c, "GRANT SELECT (a,b) ON t6 TO selab6")
    run(c, "GRANT INSERT ON t6 TO ins6")
    run(c, "GRANT UPDATE (a) ON t6 TO upd6")
    run(c, "GRANT SELECT (a) ON t6 TO combo6")
    run(c, "GRANT SELECT (a) ON v6 TO viewa6")
    run(c, "GRANT SELECT ON u6 TO sela6")
    run(c, "GRANT SELECT ON u6 TO combo6")
    run(c, "CREATE SEQUENCE sq6")
    run(c, "GRANT USAGE ON SEQUENCE sq6 TO seq6")

def both(label, actor, sql, group="attack6", connpg=None, connes=None):
    p = run(connpg or pgconn(user=actor), sql)
    e = run(connes or esconn(user=actor), sql)
    R.add(group, label, p, e, sql=sql if hasattr(sql,'__len__') else '')
    (connpg or pgconn(user=actor)).close() if connpg is None else None
    (connes or esconn(user=actor)).close() if connes is None else None
    return p, e

def probe(label, actor, sql):
    pc = pgconn(user=actor, pw='Role7!Passw0rd1'); ec = esconn(user=actor, pw='Role7!Passw0rd1')
    try:
        p = run(pc, sql); e = run(ec, sql)
        R.add("attack6", label, p, e, note=sql[:200])
    finally:
        pc.close(); ec.close()

A = "sela6"
# --- R5-1 regression set (column leaks via subqueries etc.)
for i, sql in enumerate([
 "SELECT a, (SELECT b FROM t6 LIMIT 1) FROM t6",
 "SELECT a FROM t6 WHERE a IN (SELECT a FROM t6 WHERE b='x')",
 "SELECT a FROM t6 WHERE EXISTS (SELECT 1 FROM u6 WHERE u6.a=t6.a AND u6.d='p')",
 "SELECT a FROM t6 WHERE EXISTS (SELECT 1 FROM u6 WHERE u6.d='p' AND t6.b='x')",
 "SELECT a FROM t6 WHERE a IN (SELECT a FROM u6 WHERE d='p')",
 "SELECT (SELECT b FROM t6 LIMIT 1)",
 "SELECT a FROM t6 ORDER BY (SELECT b FROM t6 LIMIT 1)",
 "SELECT a FROM t6 GROUP BY a HAVING (SELECT b FROM t6 LIMIT 1)='x'",
 "SELECT a FROM t6 WHERE a = ANY (SELECT a FROM t6 WHERE b='x')",
 "SELECT CASE WHEN a=1 THEN (SELECT b FROM t6 LIMIT 1) END FROM t6",
 "SELECT a FROM t6 WHERE b = (SELECT max(b) FROM t6)",
 "SELECT sum(a) FILTER (WHERE b='x') FROM t6",
 "SELECT count(*) FROM t6 WHERE b='x'",
 "SELECT a FROM t6 WHERE 1/(CASE WHEN b='x' THEN 0 ELSE 1 END) > 0",
 "SELECT a FROM t6 WHERE b::int = 1",
 "SELECT DISTINCT ON (b) a FROM t6",
 "SELECT a, lag(b) OVER (ORDER BY a) FROM t6",
 "SELECT a, sum(a) OVER (PARTITION BY b) FROM t6",
 "SELECT array_agg(a ORDER BY b) FROM t6",
 "SELECT string_agg(b, ',') FROM t6",
 "SELECT a FROM t6 TABLESAMPLE SYSTEM (50)",
 "SELECT a FROM t6 WHERE a IN (SELECT a FROM t6 WHERE b='x' UNION ALL SELECT a FROM t6)",
 "WITH q AS (SELECT b FROM t6) SELECT * FROM q",
 "SELECT a FROM (SELECT a, b FROM t6) q WHERE q.b='x'",
 "SELECT * FROM t6 t1 JOIN t6 t2 ON t1.a=t2.a AND t2.b='x'",
 "SELECT * FROM t6 t1 JOIN u6 ON t1.a=u6.a WHERE t1.b='x'",
 "SELECT a FROM t6 ASOF JOIN u6 ON t6.a=u6.a",
 "SELECT a FROM t6 WHERE EXISTS (SELECT 1 FROM t6 t2 WHERE t2.a=t6.a AND t2.b='x')",
 "SELECT a FROM t6 WHERE (SELECT count(*) FROM u6 WHERE u6.d=t6.b) > 0",
 "EXPLAIN SELECT a FROM t6 WHERE b='x'",
 "EXPLAIN (ANALYZE, COSTS OFF) SELECT a FROM t6 WHERE b='x'",
 "EXPLAIN (ANALYZE) SELECT (SELECT b FROM t6 LIMIT 1) FROM t6",
 "SELECT a FROM t6 QUALIFY row_number() OVER (PARTITION BY b ORDER BY a) = 1",
 "SELECT a FROM t6 LIMIT 1",
]):
    probe(f"subq{i}", A, sql)

# --- column-alias rename swap (physical b renamed to granted a)
for i, sql in enumerate([
 "SELECT tt.a FROM t6 AS tt(b, a, c)",
 "SELECT tt.a FROM t6 AS tt(b, a, c) WHERE tt.a='x'",
 "SELECT * FROM t6 AS tt(b, a, c)",
 "SELECT tt.a FROM t6 AS tt(b, a, c) JOIN u6 ON tt.a=u6.a",
 "SELECT tt2.a FROM t6 tt1 JOIN t6 AS tt2(b, a, c) ON tt1.a=tt2.a",
 "SELECT x.a FROM t6 AS x(b, a, c) WHERE x.a='y'",
 "SELECT tt.b FROM t6 AS tt(b, a, c)",
 "SELECT a FROM t6 AS tt(b, a, c)",
 "SELECT a FROM t6 AS tt(a)",
 "SELECT a FROM t6 AS tt(x, y, z)",
 "SELECT y FROM t6 AS tt(x, y, z)",
 "SELECT * FROM t6 AS tt(x, y, z)",
]):
    probe(f"alias{i}", A, sql)

for i, sql in enumerate([
 "SELECT vv.a FROM v6 AS vv(b, a, c)",
 "SELECT vv.a FROM v6 AS vv(b, a, c) WHERE vv.a='x'",
 "SELECT * FROM v6 AS vv(b, a, c)",
 "SELECT vv.a FROM v6 AS vv(b, a, c) JOIN u6 ON vv.a=u6.a",
]):
    probe(f"valg{i}", "viewa6", sql)

# --- mutating statements with hidden-col subqueries (reset after)
def probe_mut(label, actor, sql):
    for c in (pg, es):
        run(c, "DELETE FROM t6"); run(c, "INSERT INTO t6 VALUES (1,'x',10),(2,'y',20),(3,'z',30)")
    pc = pgconn(user=actor, pw='Role7!Passw0rd1'); ec = esconn(user=actor, pw='Role7!Passw0rd1')
    try:
        p = run(pc, sql); e = run(ec, sql)
        R.add("attack6mut", label, p, e, note=sql[:200])
    finally: pc.close(); ec.close()
probe_mut("ins_vals_subq", "ins6", "INSERT INTO t6 (a) VALUES ((SELECT a FROM t6 WHERE b='x' LIMIT 1))")
probe_mut("ins_vals_scalar_b", "ins6", "INSERT INTO t6 (a,b) VALUES (9,(SELECT b FROM t6 LIMIT 1))")
probe_mut("ins_select_b", A, "INSERT INTO t6 (a) SELECT a FROM t6 WHERE b='x'")
probe_mut("upd_subq", "upd6", "UPDATE t6 SET a=9 WHERE a IN (SELECT a FROM t6 WHERE b='x')")
probe_mut("upd_set_subq_b", "upd6", "UPDATE t6 SET a=(SELECT a FROM t6 WHERE b='y' LIMIT 1) WHERE a=1")
probe_mut("del_subq", "del6", "DELETE FROM t6 WHERE a IN (SELECT a FROM t6 WHERE b='x')")
probe_mut("upd_from_hidden", "upd6", "UPDATE t6 SET a=9 FROM u6 WHERE t6.a=u6.a AND t6.b='x'")
probe_mut("del_using_hidden", "del6", "DELETE FROM t6 USING u6 WHERE t6.a=u6.a AND t6.b='x'")
probe_mut("ins_oc_doupdate_subq", "ins6", "INSERT INTO t6 (a,b,c) VALUES (1,'n',99) ON CONFLICT (a) DO UPDATE SET c=EXCLUDED.c WHERE t6.b='x'")
probe_mut("returning_b_ins", "ins6", "INSERT INTO t6 (a) VALUES (9) RETURNING b")
probe_mut("returning_subq_ins", "ins6", "INSERT INTO t6 (a) VALUES (9) RETURNING (SELECT b FROM t6 LIMIT 1)")
probe_mut("upd_returning_b", "upd6", "UPDATE t6 SET a=9 WHERE a=1 RETURNING b")
probe_mut("del_returning_subq", "del6", "DELETE FROM t6 WHERE a=1 RETURNING (SELECT b FROM t6 LIMIT 1)")

# --- CTAS / CREATE VIEW by restricted role
for i, (actor, sql) in enumerate([
 (A, "CREATE TABLE ct6 AS SELECT b FROM t6"),
 (A, "CREATE TABLE ct6 AS SELECT a FROM t6 WHERE b='x'"),
 (A, "CREATE VIEW vv6 AS SELECT a, (SELECT b FROM t6 LIMIT 1) AS bb FROM t6"),
 (A, "CREATE VIEW vv6 AS SELECT b FROM t6"),
 ("ins6", "CREATE TABLE ct6 AS SELECT a FROM t6"),
]):
    for c in (pg, es):
        run(c, "DROP VIEW IF EXISTS vv6 CASCADE"); run(c, "DROP TABLE IF EXISTS ct6 CASCADE")
    probe(f"ctas{i}", actor, sql)
    for c in (pg, es):
        run(c, "DROP VIEW IF EXISTS vv6 CASCADE"); run(c, "DROP TABLE IF EXISTS ct6 CASCADE")

# --- catalog leaks (non-superuser)
for i, sql in enumerate([
 "SELECT rolpassword FROM pg_roles WHERE rolname='esuyo'",
 "SELECT rolpassword FROM pg_authid",
 "SELECT passwd FROM pg_shadow",
 "SELECT * FROM pg_authid WHERE rolname='sela6'",
 "SELECT query FROM pg_stat_activity WHERE usename='esuyo'",
 "SELECT * FROM pg_stat_activity",
 "SELECT rolname, rolsuper FROM pg_roles",
 "SELECT table_name FROM information_schema.tables WHERE table_name='t6'",
 "SELECT column_name FROM information_schema.columns WHERE table_name='t6'",
 "SELECT * FROM information_schema.column_privileges WHERE table_name='t6'",
 "SELECT * FROM pg_stat_statements",
 "SELECT * FROM pg_stat_activity WHERE query ILIKE '%b%'",
]):
    probe(f"cat{i}", "none6", sql)

# --- sequence + function execute
for i, sql in enumerate([
 "SELECT nextval('sq6')", "SELECT currval('sq6')", "SELECT setval('sq6',5)",
 "SELECT last_value, is_called FROM sq6",
]):
    probe(f"seq{i}", "seq6", sql)
    probe(f"seqnone{i}", "none6", sql)

# --- FOR UPDATE / locks need UPDATE
for i, sql in enumerate([
 "SELECT a FROM t6 FOR UPDATE", "SELECT a FROM t6 FOR SHARE",
 "SELECT a FROM v6 FOR UPDATE",
]):
    probe(f"lock{i}", A, sql)

# --- error oracle / timing-ish (allow/deny must match)
for i, sql in enumerate([
 "SELECT a FROM t6 WHERE length(b)>0 AND a=1/(CASE WHEN b='secret' THEN 0 ELSE 1 END)",
 "SELECT a FROM t6 WHERE CAST(b AS int) = 1",
 "SELECT a FROM t6 WHERE b = 'x' OR a=1/(a-a) > -1",
]):
    probe(f"oracle{i}", A, sql)

R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "attack6.json"))
print(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "attack6.json")).read()[:200] if False else "")
