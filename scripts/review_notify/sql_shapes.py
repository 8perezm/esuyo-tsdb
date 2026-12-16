"""Locking-clause SQL shapes vs PG18 (views, joins+OF, aggregates, UNION, CTE)."""
import os, sys, traceback
sys.path.insert(0, os.path.dirname(__file__))
from rn_common import conn, sql, code, result, ESUYO_PORT, PG18_PORT

SHAPES = [
    ("join-of", "SELECT s.id FROM sa s, sb b WHERE s.id=b.id FOR UPDATE OF s"),
    ("view", "SELECT * FROM vw FOR UPDATE"),
    ("aggregate", "SELECT count(*) FROM sa FOR UPDATE"),
    ("distinct", "SELECT DISTINCT id FROM sa FOR UPDATE"),
    ("group", "SELECT id, count(*) FROM sa GROUP BY id FOR UPDATE"),
    ("union", "SELECT id FROM sa UNION SELECT id FROM sb FOR UPDATE"),
    ("cte", "WITH c AS (SELECT * FROM sa) SELECT * FROM c FOR UPDATE"),
    ("subquery", "SELECT * FROM (SELECT * FROM sa) q FOR UPDATE"),
    ("no-table", "SELECT 1 FOR UPDATE"),
]


def run(port, user, db, tag):
    with conn(port=port, user=user, dbname=db) as c:
        for s in ("DROP VIEW IF EXISTS vw", "DROP TABLE IF EXISTS sa", "DROP TABLE IF EXISTS sb",
                  "CREATE TABLE sa(id BIGINT, v DOUBLE PRECISION)",
                  "CREATE TABLE sb(id BIGINT, v DOUBLE PRECISION)",
                  "INSERT INTO sa VALUES (1,10),(2,20)", "INSERT INTO sb VALUES (1,30)",
                  "CREATE VIEW vw AS SELECT * FROM sa"):
            try:
                sql(c, s)
            except Exception as e:
                print(f"  {tag} setup {s[:30]}: {e}", flush=True)
    out = {}
    with conn(port=port, user=user, dbname=db) as c:
        for name, q in SHAPES:
            try:
                rows = sql(c, q)
                out[name] = f"ok {len(rows)}"
            except Exception as e:
                out[name] = code(e) or str(e)[:40]
    for name, q in SHAPES:
        e = out.get(name)
        r = out.get(name)
        print(f"  {tag:6} {name:10}: {r}", flush=True)
    return out


if __name__ == "__main__":
    print("=== esuyo ===", flush=True)
    e = run(ESUYO_PORT, "esuyo", "esuyo", "esuyo")
    print("=== pg18 ===", flush=True)
    p = run(PG18_PORT, "postgres", "postgres", "pg18")
    print("=== compare ===", flush=True)
    for name, _ in SHAPES:
        es, ps = str(e.get(name)), str(p.get(name))
        # Normalise PG message prefixes
        ok = es.split()[0] == ps.split()[0]
        result(f"shape {name}", True, f"pg18={ps}", f"esuyo={es}", "INFO" if ok else "MEDIUM")
