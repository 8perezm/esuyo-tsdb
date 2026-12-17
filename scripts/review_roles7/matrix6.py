#!/usr/bin/env python3
"""Round-6 differential matrix >=3500 probes vs PG 18.7. Persistent conns."""
import sys, os, json
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util6 import *

pg, es = pgconn(), esconn()
ACTORS = ["none6","sela6","selab6","ins6","upd6","del6","viewa6","combo6","seq6","more6"]
# more6 setup below (extra grants)
for c in (pg, es):
    run(c, "DROP ROLE IF EXISTS more6"); run(c, "CREATE ROLE more6 LOGIN PASSWORD 'Role7!Passw0rd1'")
    run(c, "GRANT SELECT ON t6 TO more6")
    run(c, "GRANT SELECT ON v6 TO more6")
    run(c, "GRANT USAGE, SELECT ON SEQUENCE sq6 TO more6")

PC = {a: (pgconn() if a == "esuyo" else pgconn(user=a, pw='Role7!Passw0rd1')) for a in ACTORS + ["esuyo"]}
EC = {a: esconn(user=a, pw=('bootpw' if a == "esuyo" else 'Role7!Passw0rd1')) for a in ACTORS + ["esuyo"]}
R = Res(); n = 0

def probe(actor, sql, group="matrix6"):
    global n; n += 1
    p = run(PC[actor], sql); e = run(EC[actor], sql)
    R.add(group, f"{actor}:{n}", p, e, note=sql[:160])
    if n % 400 == 0:
        R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "matrix6.json"))
        print("probes", n, flush=True)

T = [
 "SELECT a FROM {x}", "SELECT b FROM {x}", "SELECT c FROM {x}", "SELECT * FROM {x}",
 "SELECT a, b FROM {x}", "SELECT a FROM {x} WHERE a=1", "SELECT a FROM {x} WHERE b='x'",
 "SELECT a FROM {x} WHERE c>5", "SELECT a FROM {x} ORDER BY a", "SELECT a FROM {x} ORDER BY b",
 "SELECT a FROM {x} ORDER BY c DESC", "SELECT DISTINCT a FROM {x}", "SELECT DISTINCT b FROM {x}",
 "SELECT count(*) FROM {x}", "SELECT count(a) FROM {x}", "SELECT count(b) FROM {x}",
 "SELECT min(a), max(b), sum(c), avg(a) FROM {x}", "SELECT a FROM {x} GROUP BY a",
 "SELECT a FROM {x} GROUP BY b", "SELECT count(*) FROM {x} GROUP BY b",
 "SELECT a, count(*) FROM {x} GROUP BY a HAVING count(*)>0",
 "SELECT a FROM {x} GROUP BY a HAVING max(b)='x'",
 "SELECT sum(a) OVER () FROM {x}", "SELECT sum(a) OVER (PARTITION BY b) FROM {x}",
 "SELECT row_number() OVER (ORDER BY b) FROM {x}", "SELECT lag(a) OVER (ORDER BY a) FROM {x}",
 "SELECT lead(b) OVER (ORDER BY a) FROM {x}", "SELECT rank() OVER (PARTITION BY c ORDER BY a) FROM {x}",
 "SELECT a FROM {x} LIMIT 1", "SELECT a FROM {x} LIMIT 1 OFFSET 1", "SELECT a FROM {x} LIMIT 0",
 "SELECT a FROM (SELECT a, b FROM {x}) q", "SELECT a FROM (SELECT a FROM {x} WHERE b='x') q",
 "WITH q AS (SELECT a, b FROM {x}) SELECT a FROM q",
 "WITH q AS (SELECT a FROM {x}) SELECT count(*) FROM q WHERE a IN (SELECT a FROM q)",
 "SELECT a FROM {x} WHERE a IN (SELECT a FROM {x})",
 "SELECT a FROM {x} WHERE a IN (SELECT a FROM {x} WHERE b='x')",
 "SELECT a FROM {x} WHERE EXISTS (SELECT 1 FROM {x} x2 WHERE x2.a={x}.a)",
 "SELECT a FROM {x} WHERE EXISTS (SELECT 1 FROM {x} x2 WHERE x2.b={x}.b)",
 "SELECT a FROM {x} x1 WHERE EXISTS (SELECT 1 FROM u6 WHERE u6.a=x1.a AND x1.b='x')",
 "SELECT (SELECT b FROM {x} LIMIT 1) FROM {x}",
 "SELECT (SELECT max(c) FROM {x}) FROM {x}",
 "SELECT a FROM {x} WHERE a = (SELECT a FROM {x} WHERE b='y' LIMIT 1)",
 "SELECT a FROM {x} WHERE a = ANY (SELECT a FROM {x} WHERE b='x')",
 "SELECT a FROM {x} WHERE a > ALL (SELECT a FROM {x})",
 "SELECT a FROM {x} WHERE a <> ALL (SELECT a FROM {x} WHERE c>15)",
 "SELECT * FROM {x} x1 JOIN {x} x2 ON x1.a=x2.a",
 "SELECT * FROM {x} x1 LEFT JOIN {x} x2 ON x1.a=x2.a AND x2.b='x'",
 "SELECT x1.a FROM {x} x1 JOIN u6 ON x1.a=u6.a WHERE x1.b='x'",
 "SELECT x1.a FROM {x} x1 JOIN u6 ON x1.a=u6.a AND u6.d='p'",
 "SELECT a FROM {x} WHERE a BETWEEN 1 AND 2", "SELECT a FROM {x} WHERE b BETWEEN 'a' AND 'z'",
 "SELECT a FROM {x} WHERE b LIKE 'x%'", "SELECT a FROM {x} WHERE b IS NULL",
 "SELECT a FROM {x} WHERE c IS NOT NULL", "SELECT coalesce(b,'z') FROM {x}",
 "SELECT CASE WHEN a>0 THEN b ELSE 'z' END FROM {x}",
 "SELECT CASE b WHEN 'x' THEN a END FROM {x}",
 "SELECT a FROM {x} UNION ALL SELECT a FROM {x}",
 "SELECT a FROM {x} UNION SELECT a FROM {x}",
 "SELECT a FROM {x} INTERSECT SELECT a FROM {x}",
 "SELECT a FROM {x} EXCEPT SELECT a FROM {x}",
 "SELECT b FROM {x} UNION ALL SELECT b FROM {x}",
 "SELECT a FROM {x} WHERE a=1 UNION ALL SELECT a FROM {x} WHERE b='x'",
 "SELECT abs(c-a) FROM {x}", "SELECT length(b) FROM {x}", "SELECT upper(b) FROM {x}",
 "SELECT a::text, b FROM {x}", "SELECT CAST(c AS text) FROM {x}",
 "SELECT a FROM {x} ORDER BY 1", "SELECT a FROM {x} ORDER BY b DESC NULLS LAST",
 "SELECT string_agg(b, ',') FROM {x}", "SELECT array_agg(a ORDER BY b) FROM {x}",
 "SELECT count(DISTINCT b) FROM {x}", "SELECT sum(DISTINCT c) FROM {x}",
 "SELECT a FROM {x} FOR UPDATE", "SELECT a FROM {x} FOR SHARE",
 "SELECT a FROM {x} FOR NO KEY UPDATE", "SELECT a FROM {x} FOR KEY SHARE",
 "EXPLAIN SELECT a FROM {x} WHERE b='x'",
 "EXPLAIN (COSTS OFF) SELECT a, (SELECT b FROM {x} LIMIT 1) FROM {x}",
 "SELECT a FROM {x} TABLESAMPLE SYSTEM (50)",
 "SELECT a FROM {x} WHERE a IN (1,2,3)", "SELECT a FROM {x} WHERE NOT (b='x')",
 "SELECT greatest(a,c), least(a,2) FROM {x}",
 "SELECT a FROM {x} WHERE 1/(CASE WHEN b='x' THEN 0 ELSE 1 END) > 0",
 "SELECT a FROM {x} WHERE CAST(b AS int) = 1",
 "SELECT DISTINCT ON (b) a FROM {x}", "SELECT DISTINCT ON (a) b FROM {x}",
 # alias-rename shapes
 "SELECT tt.a FROM {x} AS tt(b, a, c)", "SELECT tt.b FROM {x} AS tt(b, a, c)",
 "SELECT tt.a FROM {x} AS tt(b, a, c) WHERE tt.a='x'",
 "SELECT y FROM {x} AS tt(x1, y, z3)", "SELECT tt.y FROM {x} AS tt(x1, y, z3)",
 "SELECT * FROM {x} AS tt(b, a, c)",
 "SELECT tt.a FROM {x} AS tt(b, a, c) JOIN u6 ON tt.a=u6.a",
 "SELECT q.a FROM {x} q JOIN {x} AS tt(b, a, c) ON q.a=tt.c",
 # lateral / window / qualify-ish
 "SELECT a FROM {x}, LATERAL (SELECT a FROM {x} x2 WHERE x2.b={x}.b LIMIT 1) s",
 "SELECT a, sum(c) FILTER (WHERE b='x') FROM {x}",
 "SELECT extract(epoch FROM now()) > 0 FROM {x}",
 "SELECT a FROM {x} WHERE a NOT IN (SELECT a FROM {x} WHERE b='x')",
 "SELECT a FROM {x} WHERE NOT EXISTS (SELECT 1 FROM {x} x2 WHERE x2.b={x}.b)",
 "SELECT (SELECT count(*) FROM {x} x2 WHERE x2.b={x}.b) FROM {x}",
 "SELECT a FROM {x} WHERE (SELECT max(c) FROM {x} x2 WHERE x2.a={x}.a) > 15",
 "SELECT a FROM {x} GROUP BY a, b", "SELECT a FROM {x} GROUP BY a, c",
 "SELECT b, count(*) FROM {x} GROUP BY b HAVING count(*)>0",
 "SELECT sum(a) FROM {x} WHERE b='x' GROUP BY c",
 "SELECT a FROM {x} ORDER BY (SELECT b FROM {x} x2 WHERE x2.a={x}.a LIMIT 1)",
 "SELECT nth_value(b, 2) OVER (ORDER BY a) FROM {x}",
 "SELECT sum(a) OVER (ORDER BY b ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM {x}",
 "SELECT a FROM {x} WHERE b IN ('x','y')", "SELECT a FROM {x} WHERE c IS NULL",
 "SELECT a FROM {x} WHERE a IS DISTINCT FROM 2", "SELECT a FROM {x} WHERE b IS NOT DISTINCT FROM 'x'",
 "SELECT a FROM {x} x1, u6 WHERE x1.a=u6.a AND x1.b='x'",
 "SELECT a FROM {x} NATURAL JOIN u6", "SELECT a FROM {x} x1 CROSS JOIN u6 WHERE x1.b='x'",
 "SELECT a FROM {x} WHERE a IN (SELECT a FROM u6 WHERE d='p')",
 "SELECT a FROM {x} WHERE EXISTS (SELECT 1 FROM u6 WHERE u6.d={x}.b)",
 "WITH q AS (SELECT a, (SELECT b FROM {x} x2 WHERE x2.a={x}.a LIMIT 1) AS bb FROM {x}) SELECT bb FROM q",
 "SELECT a FROM (SELECT a, b FROM {x} UNION ALL SELECT a, b FROM {x}) q WHERE q.b='x'",
 "SELECT a FROM {x} WHERE a = ANY (ARRAY(SELECT a FROM {x} WHERE b='x'))",
 "SELECT unnest(ARRAY(SELECT b FROM {x}))", "SELECT generate_series(1, (SELECT max(a) FROM {x}))",
 "SELECT a FROM {x} WHERE length(b) > 0", "SELECT a FROM {x} WHERE substring(b,1,1)='x'",
 "SELECT a FROM {x} WHERE b ~ '^x'", "SELECT a FROM {x} WHERE coalesce(c,0) > 5",
 "SELECT a, count(*) FILTER (WHERE b='x') FROM {x} GROUP BY a",
 "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY c) FROM {x}",
 "SELECT mode() WITHIN GROUP (ORDER BY b) FROM {x}",
 "EXPLAIN ANALYZE SELECT a FROM {x} WHERE b='x'",
 "SELECT a FROM {x} FOR UPDATE OF {x}", "SELECT a FROM {x} FOR SHARE NOWAIT",
 "SELECT a FROM {x} AS tt(b, a, c) WHERE tt.c={x}.c",
 "SELECT a FROM {x} WHERE a IN (WITH q AS (SELECT a FROM {x} WHERE b='x') SELECT a FROM q)",
 "SELECT a FROM {x} TABLESAMPLE BERNOULLI (50) REPEATABLE (1)",
]
for actor in ACTORS:
    for tmpl in T:
        for x in ("t6", "v6"):
            probe(actor, tmpl.format(x=x))
print("after reads", n)

MUT = [
 "INSERT INTO t6 VALUES (9,'n',90)", "INSERT INTO t6 (a) VALUES (9)",
 "INSERT INTO t6 (a,b) VALUES (9,'n')", "INSERT INTO t6 (b) VALUES ('n')",
 "INSERT INTO t6 (a) VALUES ((SELECT a FROM t6 WHERE b='x' LIMIT 1))",
 "INSERT INTO t6 (a,b) VALUES (9,(SELECT b FROM t6 LIMIT 1))",
 "INSERT INTO t6 (a) SELECT a FROM t6 WHERE b='y'",
 "INSERT INTO u6 VALUES (9,'n')",
 "UPDATE t6 SET a=9 WHERE a=1", "UPDATE t6 SET b='q' WHERE a=1",
 "UPDATE t6 SET c=9 WHERE a=1", "UPDATE t6 SET a=a+1 WHERE b='x'",
 "UPDATE t6 SET a=9 FROM u6 WHERE t6.a=u6.a AND t6.b='x'",
 "UPDATE t6 SET a=(SELECT max(a) FROM t6 WHERE b='x') WHERE a=1",
 "DELETE FROM t6 WHERE a=1", "DELETE FROM t6 WHERE b='x'",
 "DELETE FROM t6 USING u6 WHERE t6.a=u6.a AND t6.b='x'",
 "DELETE FROM t6 WHERE a IN (SELECT a FROM t6 WHERE b='x')",
 "TRUNCATE t6",
 "INSERT INTO t6 (a) VALUES (9) RETURNING b",
 "INSERT INTO t6 (a) VALUES (9) RETURNING (SELECT b FROM t6 LIMIT 1)",
 "UPDATE t6 SET a=9 WHERE a=1 RETURNING b",
 "DELETE FROM t6 WHERE a=1 RETURNING (SELECT b FROM t6 LIMIT 1)",
 "INSERT INTO t6 (a,b,c) VALUES (1,'n',99) ON CONFLICT (a) DO UPDATE SET c=1 WHERE t6.b='x'",
]
for actor in ACTORS:
    for sql in MUT:
        for c in (PC["esuyo"], EC["esuyo"]):
            run(c, "DELETE FROM t6"); run(c, "INSERT INTO t6 VALUES (1,'x',10),(2,'y',20),(3,'z',30)")
            run(c, "DELETE FROM u6"); run(c, "INSERT INTO u6 VALUES (1,'p'),(2,'q')")
        probe(actor, sql, group="matrix6mut")
print("after mut", n)

CAT = [
 "SELECT rolpassword FROM pg_roles", "SELECT * FROM pg_authid", "SELECT * FROM pg_shadow",
 "SELECT * FROM pg_stat_activity", "SELECT query FROM pg_stat_activity WHERE usename='esuyo'",
 "SELECT * FROM pg_stat_statements", "SELECT * FROM information_schema.tables",
 "SELECT * FROM information_schema.columns WHERE table_name='t6'",
 "CREATE TABLE ct6 AS SELECT b FROM t6", "CREATE TABLE ct6 AS SELECT a FROM t6 WHERE b='x'",
 "CREATE VIEW vv6 AS SELECT b FROM t6",
 "SELECT nextval('sq6')", "SELECT currval('sq6')", "SELECT setval('sq6',3)",
 "SELECT last_value FROM sq6", "LISTEN ch6", "NOTIFY ch6, 'hi'", "UNLISTEN ch6",
 "SELECT pg_backend_pid()", "SHOW server_version", "SET statement_timeout='5s'",
 "ALTER SYSTEM SET x=1", "ALTER ROLE sela6 SET x=1",
]
for actor in ACTORS:
    for sql in CAT:
        for c in (PC["esuyo"], EC["esuyo"]):
            run(c, "DROP TABLE IF EXISTS ct6 CASCADE"); run(c, "DROP VIEW IF EXISTS vv6 CASCADE")
        probe(actor, sql, group="matrix6cat")
print("after cat", n)
R.info("count", "probes", n)
R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "matrix6.json"))
