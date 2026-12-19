"""R5 finding: column-level SELECT grants are not enforced for columns
referenced inside subqueries / CTEs / derived tables.

Minimal repro + variant sweep against PostgreSQL 18.7 and this branch.
"""
from __future__ import annotations
import time
import util

R = util.Result()
s = str(int(time.time()))[-6:]
t = "cb_" + s
role = "cbr_" + s


def setup():
    for kind, fn, admin, pw in (("PG", util.pgconn, "miguel", "pgpw"),
                                ("ES", util.esconn, "esuyo", "bootpw")):
        c = fn(admin, pw)
        for sql in [f"CREATE ROLE {role} LOGIN PASSWORD 'pw'",
                    (f"CREATE TABLE {t} (a int, b text, c double precision)" if kind == "PG"
                     else f"CREATE TABLE {t} (a LONG, b SYMBOL, c DOUBLE)"),
                    f"INSERT INTO {t} VALUES (1,'x',1.5),(2,'y',2.5)",
                    f"GRANT SELECT (a) ON {t} TO {role}"]:
            try: c.execute(sql)
            except Exception as e: R.info("setup", f"{kind}:{sql[:40]}", str(e)[:100])
        c.close()


def probe(label, sql):
    pg = util.outcome(lambda: util.pgconn(role, "pw").execute(sql).fetchall())
    es = util.outcome(lambda: util.esconn(role, "pw").execute(sql).fetchall())
    R.add("colbypass", label, pg, es)


def main():
    setup()
    cases = {
        "control_select_a": f"SELECT a FROM {t}",
        "control_select_b": f"SELECT b FROM {t}",
        "control_where_b": f"SELECT a FROM {t} WHERE b = 'x'",
        "in_subquery_where_b": f"SELECT a FROM {t} WHERE a IN (SELECT a FROM {t} WHERE b = 'x')",
        "in_subquery_select_b": f"SELECT a FROM {t} WHERE a IN (SELECT b FROM {t})",
        "exists_subquery_where_b": f"SELECT a FROM {t} WHERE EXISTS (SELECT 1 FROM {t} t2 WHERE t2.a = {t}.a AND t2.b = 'x')",
        "scalar_subquery_where_b": f"SELECT a FROM {t} WHERE a = (SELECT a FROM {t} WHERE b = 'x' LIMIT 1)",
        "any_subquery_where_b": f"SELECT a FROM {t} WHERE a = ANY (SELECT a FROM {t} WHERE b = 'x')",
        "all_subquery_where_b": f"SELECT a FROM {t} WHERE a > ALL (SELECT a FROM {t} WHERE b = 'x')",
        "cte_where_b": f"WITH x AS (SELECT a FROM {t} WHERE b = 'x') SELECT a FROM x",
        "derived_where_b": f"SELECT a FROM (SELECT a FROM {t} WHERE b = 'x') q",
        "union_hidden": f"SELECT a FROM {t} UNION SELECT a FROM {t} WHERE b = 'x'",
        "proj_scalar_b": f"SELECT a, (SELECT b FROM {t} LIMIT 1) FROM {t}",
        "window_partition_b": f"SELECT a, count(*) OVER (PARTITION BY b) FROM {t}",
        "orderby_b_in_sub": f"SELECT a FROM {t} WHERE a IN (SELECT a FROM {t} ORDER BY b LIMIT 1)",
    }
    for label, sql in cases.items():
        probe(label, sql)
    R.save(util.os.path.join(util.ROOT, "run/colbypass5.json"))
    print("SUMMARY", R.summary())
    for r in R.rows:
        if r["severity"] in ("SECURITY", "AVAIL"):
            print(r["severity"], r["label"], "| PG", str(r["pg"])[:90], "| ES", str(r["es"])[:90])


if __name__ == "__main__":
    main()
