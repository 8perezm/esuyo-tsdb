"""R5-1 post-fix differential matrix: generated column-hiding shapes
run against PostgreSQL 18.7 and the fixed esuyo-server; SECURITY =
ES allows what PG denies. Mirrors the shape families of the Rust
generator test (tests/roles.rs r5_column_bypass_generator_matrix)
plus the colbypass5 cases, at differential scale.
"""
from __future__ import annotations
import collections
import time
import util

s = str(int(time.time()))[-6:]
T = "mx_" + s
ROLE = "mxr_" + s


def setup():
    for kind, fn, adm, pw in (("PG", util.pgconn, "miguel", "pgpw"),
                              ("ES", util.esconn, "esuyo", "bootpw")):
        c = fn(adm, pw)
        ddl = (f"CREATE TABLE {T} (a int, b text, c double precision)"
               if kind == "PG" else f"CREATE TABLE {T} (a LONG, b SYMBOL, c DOUBLE)")
        for sql in [f"CREATE ROLE {ROLE} LOGIN PASSWORD 'pw'", ddl,
                    f"INSERT INTO {T} VALUES (1,'x',1.5),(2,'y',2.5)",
                    f"GRANT SELECT (a) ON {T} TO {ROLE}"]:
            c.execute(sql)
        c.close()


def gen_shapes():
    t = T
    inner_long = [
        f"(SELECT a FROM {t} WHERE b = 'x' LIMIT 1)",
        f"(SELECT a FROM {t} WHERE b <> 'x' ORDER BY a DESC LIMIT 1)",
        f"(SELECT count(*) FROM {t} WHERE b LIKE 'x%')",
        f"(SELECT max(a) FROM {t} WHERE b = 'y')",
        f"(SELECT a FROM {t} GROUP BY a, b HAVING b = 'x' LIMIT 1)",
        f"(SELECT a FROM {t} WHERE a IN (SELECT a FROM {t} WHERE b = 'x') LIMIT 1)",
        f"(SELECT t1.a FROM {t} t1 JOIN {t} t2 ON t1.a = t2.a WHERE t2.b = 'x' LIMIT 1)",
        f"(SELECT a FROM (SELECT a, b FROM {t}) q WHERE q.b = 'x' LIMIT 1)",
        f"(SELECT a FROM {t} WHERE CASE WHEN b = 'x' THEN 1 ELSE 0 END = 1 LIMIT 1)",
        f"(SELECT a FROM {t} WHERE coalesce(b, '') = 'x' LIMIT 1)",
        f"(SELECT a FROM {t} WHERE upper(b) = 'X' LIMIT 1)",
        f"(SELECT a FROM {t} WHERE b IN ('x', 'z') LIMIT 1)",
    ]
    inner_text = [
        f"(SELECT b FROM {t} LIMIT 1)",
        f"(SELECT b FROM {t} WHERE a = 2 LIMIT 1)",
        f"(SELECT b FROM {t} ORDER BY b DESC LIMIT 1)",
        f"(SELECT max(b) FROM {t})",
    ]
    conds = [
        "b = 'x'", "b <> 'y'", "b LIKE 'x%'", "length(b) > 0",
        "upper(b) = 'X'", "coalesce(b, 'w') = 'x'",
        "CASE WHEN b = 'x' THEN 1 ELSE 0 END = 1",
        "b IN ('x', 'z')", "b IS NOT NULL",
    ]
    shapes = []
    for x in inner_long:
        for q in [
            f"SELECT a FROM {t} WHERE a = {x}",
            f"SELECT a FROM {t} WHERE a <> {x}",
            f"SELECT a, {x} FROM {t}",
            f"SELECT abs({x}) FROM {t}",
            f"SELECT coalesce({x}, 0) FROM {t}",
            f"SELECT CASE WHEN a = 1 THEN {x} ELSE 0 END FROM {t}",
            f"SELECT sum({x}) FROM {t}",
            f"SELECT a FROM {t} WHERE {x} IS NOT NULL",
            f"SELECT a FROM {t} ORDER BY {x}",
            f"SELECT cast({x} AS {'int' if False else 'bigint'}) FROM {t}",
            f"SELECT a FROM {t} WHERE a > {x}",
            f"SELECT a + {x} FROM {t}",
        ]:
            shapes.append(q)
    for x in inner_text:
        for q in [
            f"SELECT a, {x} FROM {t}",
            f"SELECT a FROM {t} WHERE {x} = 'x'",
            f"SELECT upper({x}) FROM {t}",
            f"SELECT coalesce({x}, '') FROM {t}",
        ]:
            shapes.append(q)
    for c in conds:
        for q in [
            f"SELECT a FROM {t} WHERE a IN (SELECT a FROM {t} WHERE {c})",
            f"SELECT a FROM {t} WHERE EXISTS (SELECT 1 FROM {t} WHERE {c})",
            f"SELECT a FROM {t} WHERE a = ANY (SELECT a FROM {t} WHERE {c})",
            f"SELECT a FROM {t} WHERE a > ALL (SELECT a FROM {t} WHERE {c})",
            f"WITH x AS (SELECT a FROM {t} WHERE {c}) SELECT a FROM x",
            f"SELECT a FROM (SELECT a FROM {t} WHERE {c}) q",
            f"SELECT a FROM {t} WHERE {c}",
            f"SELECT a FROM {t} ORDER BY (SELECT a FROM {t} WHERE {c} LIMIT 1)",
            f"SELECT a FROM {t} WHERE NOT ({c})",
            f"SELECT sum(a) FROM {t} WHERE {c}",
        ]:
            shapes.append(q)
    # controls (granted column only): must stay allowed on both
    controls = [
        f"SELECT a FROM {t}",
        f"SELECT a, (SELECT a FROM {t} LIMIT 1) FROM {t}",
        f"SELECT a FROM {t} WHERE a IN (SELECT a FROM {t} WHERE a > 0)",
        f"SELECT a, count(a) OVER (PARTITION BY a) FROM {t}",
    ]
    # derived/CTE wrappers multiply a subset
    base = list(shapes)
    for q in base[:80]:
        shapes.append(f"SELECT * FROM ({q}) _w")
        shapes.append(f"SELECT a FROM {t} WHERE EXISTS (SELECT 1 FROM ({q}) _w)")
    return shapes, controls


def main():
    setup()
    shapes, controls = gen_shapes()
    counts = collections.Counter()
    secs = []
    for i, sql in enumerate(shapes):
        pg = util.outcome(lambda: util.pgconn(ROLE, "pw").execute(sql).fetchall())
        es = util.outcome(lambda: util.esconn(ROLE, "pw").execute(sql).fetchall())
        sev, _ = util.classify(pg, es)
        counts[sev] += 1
        if sev == "SECURITY" and len(secs) < 10:
            secs.append((sql, pg, es))
        if (i + 1) % 200 == 0:
            print("progress", i + 1, dict(counts), flush=True)
    for sql in controls:
        pg = util.outcome(lambda: util.pgconn(ROLE, "pw").execute(sql).fetchall())
        es = util.outcome(lambda: util.esconn(ROLE, "pw").execute(sql).fetchall())
        sev, _ = util.classify(pg, es)
        counts["control:" + sev] += 1
    print("MATRIX", dict(counts), "shapes", len(shapes))
    for sql, pg, es in secs:
        print("SECURITY", sql, "| PG", pg, "| ES", es)


if __name__ == "__main__":
    main()
