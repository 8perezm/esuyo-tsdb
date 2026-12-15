"""Exact minimal repros quoted in docs/review-correlated.md."""
from __future__ import annotations
import psycopg

PG = "host=127.0.0.1 port=19900 dbname=postgres user=miguel"
ES = "host=127.0.0.1 port=19910 dbname=esuyo user=esuyo"


def run(cur, sql):
    try:
        cur.execute(sql)
        if cur.description is None:
            return "OK", []
        return "OK", [tuple(r) for r in cur.fetchall()]
    except Exception as e:
        return f"ERR {getattr(e,'sqlstate',None)}", str(e).splitlines()[0][:120]


def case(title, setup, queries):
    print(f"\n### {title}")
    pg = psycopg.connect(PG, autocommit=True); es = psycopg.connect(ES, autocommit=True)
    pgc, esc = pg.cursor(), es.cursor()
    for s in setup:
        run(pgc, s); run(esc, s)
    for q in queries:
        (as_, ar), (bs, br) = run(pgc, q), run(esc, q)
        flag = "MATCH" if (as_, ar) == (bs, br) else "DIFF "
        print(f"{flag} {q}")
        print(f"     PG {as_} {ar}")
        print(f"     ES {bs} {br}")
    pg.close(); es.close()


def main():
    case("R1 LATERAL aggregate: unmatched outer row dropped", [
        "DROP TABLE IF EXISTS lo2", "DROP TABLE IF EXISTS li2",
        "CREATE TABLE lo2 (id INT, k INT)",
        "CREATE TABLE li2 (k INT, v INT)",
        "INSERT INTO lo2 VALUES (1, 1), (2, 2)",
        "INSERT INTO li2 VALUES (1, 10)",
    ], [
        "SELECT lo2.id, s.m FROM lo2, LATERAL (SELECT max(li2.v) AS m FROM li2 WHERE li2.k = lo2.k) s ORDER BY lo2.id",
        "SELECT lo2.id, s.c FROM lo2, LATERAL (SELECT count(*) AS c FROM li2 WHERE li2.k = lo2.k) s ORDER BY lo2.id",
        "SELECT lo2.id, s.m FROM lo2, LATERAL (SELECT count(li2.v) AS m FROM li2 WHERE li2.k = lo2.k) s ORDER BY lo2.id",
        "SELECT lo2.id, s.m FROM lo2 LEFT JOIN LATERAL (SELECT max(li2.v) AS m FROM li2 WHERE li2.k = lo2.k) s ON true ORDER BY lo2.id",
    ])

    case("R2 EXISTS with two mixed comparisons on different inner rows", [
        "DROP TABLE IF EXISTS xo", "DROP TABLE IF EXISTS xi",
        "CREATE TABLE xo (id INT, k INT, v INT, d DOUBLE PRECISION)",
        "CREATE TABLE xi (id INT, k INT, v INT, d DOUBLE PRECISION)",
        "INSERT INTO xo VALUES (1, 1, 5, 1.5)",
        "INSERT INTO xi VALUES (1, 1, NULL, -2.0), (2, 1, 9, NULL)",
    ], [
        "SELECT xo.id FROM xo WHERE EXISTS (SELECT 1 FROM xi WHERE xi.k = xo.k AND xi.v > xo.v AND xi.d < xo.d)",
        "SELECT xo.id, EXISTS (SELECT 1 FROM xi WHERE xi.k = xo.k AND xi.v > xo.v AND xi.d < xo.d) FROM xo",
        "SELECT xo.id FROM xo WHERE NOT EXISTS (SELECT 1 FROM xi WHERE xi.k = xo.k AND xi.v > xo.v AND xi.d < xo.d)",
        "SELECT xo.id FROM xo WHERE EXISTS (SELECT 1 FROM xi WHERE xi.k = xo.k AND xi.v > xo.v)",
        "SELECT xo.id FROM xo WHERE EXISTS (SELECT 1 FROM xi WHERE xi.k = xo.k AND xi.d < xo.d)",
        "SELECT xo.id FROM xo WHERE EXISTS (SELECT 1 FROM xi WHERE xi.k = xo.k AND xi.v > xo.v AND xi.d IS NOT NULL)",
        "SELECT xo.id FROM xo WHERE EXISTS (SELECT 1 FROM xi WHERE xi.k = xo.k AND xi.v > xo.v AND xi.v < xo.v + 10)",
    ])

    case("R3 avg(int) numeric scale", [
        "DROP TABLE IF EXISTS ao2", "DROP TABLE IF EXISTS ai2",
        "CREATE TABLE ao2 (id INT)", "CREATE TABLE ai2 (v INT)",
        "INSERT INTO ao2 VALUES (1)", "INSERT INTO ai2 VALUES (1), (-3), (1)",
    ], [
        "SELECT avg(v)::text FROM ai2",
        "SELECT (SELECT avg(v)::text FROM ai2) FROM ao2",
    ])

    case("R5 scalar subquery with LIMIT n>1 (PG cardinality error)", [
        "DROP TABLE IF EXISTS sqo", "DROP TABLE IF EXISTS sqi",
        "CREATE TABLE sqo (id INT, sym TEXT)",
        "CREATE TABLE sqi (sym TEXT, ts TIMESTAMP, bid DOUBLE PRECISION)",
        "INSERT INTO sqo VALUES (1, 'A'), (2, 'B')",
        "INSERT INTO sqi VALUES ('A', '2024-01-01 01:00:00', 10), ('A', '2024-01-01 02:00:00', 20)",
    ], [
        "SELECT sqo.id, (SELECT sqi.bid FROM sqi WHERE sqi.sym = sqo.sym ORDER BY sqi.ts DESC LIMIT 2) FROM sqo ORDER BY sqo.id",
        "SELECT sqo.id, (SELECT sqi.bid FROM sqi WHERE sqi.sym = sqo.sym ORDER BY sqi.ts DESC LIMIT 1) FROM sqo ORDER BY sqo.id",
        "SELECT sqo.id, (SELECT sqi.bid FROM sqi WHERE sqi.sym = sqo.sym LIMIT 2) FROM sqo ORDER BY sqo.id",
    ])

    case("R4 asof tie: projected value differs between tied rows", [
        "DROP TABLE IF EXISTS zo", "DROP TABLE IF EXISTS zi",
        "CREATE TABLE zo (id INT, k INT, ts TIMESTAMP)",
        "CREATE TABLE zi (k INT, ts TIMESTAMP, v INT)",
        "INSERT INTO zo VALUES (1, 1, '2024-01-01 03:00:00')",
        "INSERT INTO zi VALUES (1, '2024-01-01 02:00:00', 1), (1, '2024-01-01 02:00:00', 2)",
    ], [
        "SELECT zo.id, (SELECT zi.v FROM zi WHERE zi.k = zo.k AND zi.ts <= zo.ts ORDER BY zi.ts DESC LIMIT 1) FROM zo",
        "SELECT zo.id, (SELECT zi.v FROM zi WHERE zi.k = zo.k AND zi.ts <= zo.ts ORDER BY zi.ts DESC, zi.v DESC LIMIT 1) FROM zo",
    ])


if __name__ == "__main__":
    main()
