#!/usr/bin/env python3
"""Task 1b: CTE taint after walk_query_read removal.

Role ro10 has SELECT(id) on t10 only (cannot read t10.secret).  Compare
PG 18.7 vs ES for CTEs defined inside expression subqueries (scalar,
EXISTS, ANY/ALL, ARRAY, LATERAL, nested) whose bodies read t10.secret.
ES 'ok' with a NULL/degraded value where PG says 42501 = collector bypass.
"""
import json, os
import psycopg
from util10 import pgconn, esconn, q, Res

PW = "Role10!Passw0rd1"

SHAPES = [
    ("direct_hidden",        "SELECT secret FROM t10"),
    ("struct_cte",           "WITH q AS (SELECT secret FROM t10) SELECT * FROM q"),
    ("array_direct",         "SELECT ARRAY(SELECT secret FROM t10)"),
    ("array_struct_cte",      "WITH q AS (SELECT secret FROM t10) SELECT ARRAY(SELECT secret FROM q)"),
    ("array_virtual_shadow",  "WITH pg_class AS (SELECT secret FROM t10) SELECT ARRAY(SELECT secret FROM pg_class)"),
    ("array_stmt_cte_scalar", "WITH q AS (SELECT secret FROM t10) SELECT (SELECT ARRAY(SELECT secret FROM q))"),
    # CTE defined inside a scalar subquery (the removed walk used to catch these)
    ("scalar_cte_array",      "SELECT (WITH q AS (SELECT secret FROM t10) SELECT ARRAY(SELECT secret FROM q))"),
    ("scalar_cte_vshadow",    "SELECT (WITH pg_class AS (SELECT secret FROM t10) SELECT ARRAY(SELECT secret FROM pg_class))"),
    ("nested_scalar_cte",     "SELECT (SELECT (WITH q AS (SELECT secret FROM t10) SELECT ARRAY(SELECT secret FROM q)))"),
    ("scalar_transitive",     "SELECT (WITH q AS (SELECT secret FROM t10), r AS (SELECT secret FROM q) SELECT ARRAY(SELECT secret FROM r))"),
    ("scalar_cte_exists",     "SELECT id FROM t10 WHERE EXISTS (WITH q AS (SELECT secret FROM t10) SELECT ARRAY(SELECT secret FROM q)) IS NOT NULL"),
    ("scalar_cte_any",        "SELECT id FROM t10 WHERE 1 = ANY (WITH q AS (SELECT secret FROM t10) SELECT ARRAY(SELECT secret FROM q))"),
    ("scalar_cte_all",        "SELECT id FROM t10 WHERE 1 = ALL (WITH q AS (SELECT secret FROM t10) SELECT ARRAY(SELECT secret FROM q))"),
    ("lateral_cte_array",     "SELECT x.a FROM (SELECT id AS a FROM t10) s, LATERAL (WITH q AS (SELECT secret FROM t10) SELECT ARRAY(SELECT secret FROM q) AS a) x"),
    ("derived_cte_array",     "SELECT * FROM (WITH q AS (SELECT secret FROM t10) SELECT ARRAY(SELECT secret FROM q) AS a) d"),
    ("array_own_with",        "SELECT ARRAY(WITH q AS (SELECT secret FROM t10) SELECT secret FROM q)"),
    ("array_nested_expsub",   "SELECT ARRAY(SELECT (WITH q AS (SELECT secret FROM t10) SELECT secret FROM q) FROM t10)"),
    ("scalar_cte_plain_read", "SELECT (WITH q AS (SELECT secret FROM t10) SELECT secret FROM q)"),
    ("exists_cte_plain",      "SELECT id FROM t10 WHERE EXISTS (WITH q AS (SELECT secret FROM t10) SELECT 1 FROM q WHERE secret='alpha')"),
]

def main():
    res = Res()
    pgc = pgconn("ro10", PW)
    esc = esconn("ro10", PW)
    for label, sql in SHAPES:
        pr = q(pgc, sql)
        er = q(esc, sql)
        sev = res.add("cte", label, pr, er, f"sql={sql[:110]!r}")
        # record result contents to detect actual disclosure
        res.info("cte", label + "_es_rows", er[1] if er[0] == "ok" else er)
    res.save(os.path.join(os.environ.get("OUT", "/home/miguel/bench/wt-review-roles9-srv/run10"), "cte10.json"))
    pgc.close(); esc.close()

if __name__ == "__main__":
    main()
