"""Focused, deterministic repros for individual findings."""
from __future__ import annotations
import psycopg

PG = "host=127.0.0.1 port=19900 dbname=postgres user=miguel"
ES = "host=127.0.0.1 port=19910 dbname=esuyo user=esuyo"


def run(cur, sql):
    try:
        cur.execute(sql)
        if cur.description is None:
            return "OK (no rows)"
        rows = [tuple(r) for r in cur.fetchall()]
        oids = [d.type_code for d in cur.description]
        return f"OK {rows} oids={oids}"
    except Exception as e:
        return f"ERR {getattr(e,'sqlstate',None)}: {str(e).splitlines()[0][:200]}"


def case(label, setup, queries):
    print(f"\n===== {label} =====")
    pg = psycopg.connect(PG, autocommit=True); es = psycopg.connect(ES, autocommit=True)
    pgc, esc = pg.cursor(), es.cursor()
    for s in setup:
        for name, cur in (("PG", pgc), ("ES", esc)):
            r = run(cur, s)
            if r.startswith("ERR"):
                print(f"  setup {name} {s[:60]}: {r}")
    for q in queries:
        a, b = run(pgc, q), run(esc, q)
        mark = "   " if a == b else "!! "
        print(f"{mark}{q}")
        print(f"     PG {a}")
        print(f"     ES {b}")
    pg.close(); es.close()


def main():
    # A1: comma LATERAL with aggregate subquery, empty inner group.
    case("A1 lateral aggregate drops unmatched outer rows", [
        "DROP TABLE IF EXISTS lo", "DROP TABLE IF EXISTS li",
        "CREATE TABLE lo (id INT, k INT)",
        "CREATE TABLE li (k INT, v INT)",
        "INSERT INTO lo VALUES (1, 1), (2, 2)",
        "INSERT INTO li VALUES (1, 10)",
    ], [
        "SELECT lo.id, s.m FROM lo, LATERAL (SELECT max(li.v) AS m FROM li WHERE li.k = lo.k) s ORDER BY lo.id",
        "SELECT lo.id, s.c FROM lo, LATERAL (SELECT count(*) AS c FROM li WHERE li.k = lo.k) s ORDER BY lo.id",
        "SELECT lo.id, s.m FROM lo LEFT JOIN LATERAL (SELECT max(li.v) AS m FROM li WHERE li.k = lo.k) s ON true ORDER BY lo.id",
        "SELECT lo.id, (SELECT max(li.v) FROM li WHERE li.k = lo.k) FROM lo ORDER BY lo.id",
        "SELECT lo.id, s.v FROM lo, LATERAL (SELECT li.v FROM li WHERE li.k = lo.k) s ORDER BY lo.id",
    ])

    # A2: numeric scale of avg(int) -- is it correlated-specific?
    case("A2 avg numeric scale", [
        "DROP TABLE IF EXISTS ao", "DROP TABLE IF EXISTS ai",
        "CREATE TABLE ao (id INT, k INT)",
        "CREATE TABLE ai (k INT, v INT)",
        "INSERT INTO ao VALUES (1, 1), (2, 2)",
        "INSERT INTO ai VALUES (1, 1), (1, -3), (1, 1)",
    ], [
        "SELECT avg(v) FROM ai",
        "SELECT avg(v)::text FROM ai",
        "SELECT ao.id, (SELECT avg(ai.v) FROM ai WHERE ai.k = ao.k) FROM ao ORDER BY ao.id",
        "SELECT ao.id, (SELECT sum(ai.v) FROM ai WHERE ai.k = ao.k) FROM ao ORDER BY ao.id",
        "SELECT ao.id, (SELECT avg(ai.v)::text FROM ai WHERE ai.k = ao.k) FROM ao ORDER BY ao.id",
    ])

    # A3: asof timestamptz with and without ties.
    case("A3 timestamptz asof (unique atz)", [
        "DROP TABLE IF EXISTS to_", "DROP TABLE IF EXISTS ti_",
        "CREATE TABLE to_ (id INT, k INT, atz TIMESTAMPTZ, tv INT)",
        "CREATE TABLE ti_ (k INT, atz TIMESTAMPTZ, tv INT)",
        "INSERT INTO to_ VALUES (1, 1, '2024-01-01 03:00:00+00', 0)",
        "INSERT INTO ti_ VALUES (1, '2024-01-01 01:00:00+00', 10), (1, '2024-01-01 02:00:00+00', 20)",
    ], [
        "SELECT to_.id, (SELECT ti_.tv FROM ti_ WHERE ti_.k = to_.k AND ti_.atz <= to_.atz ORDER BY ti_.atz DESC LIMIT 1) FROM to_",
        "SELECT to_.id, (SELECT ti_.tv FROM ti_ WHERE ti_.k = to_.k AND ti_.atz >= to_.atz ORDER BY ti_.atz ASC LIMIT 1) FROM to_",
    ])
    case("A3b timestamptz asof (tied atz, same tv)", [
        "INSERT INTO ti_ VALUES (1, '2024-01-01 02:00:00+00', 20)",
    ], [
        "SELECT to_.id, (SELECT ti_.tv FROM ti_ WHERE ti_.k = to_.k AND ti_.atz <= to_.atz ORDER BY ti_.atz DESC LIMIT 1) FROM to_",
    ])
    case("A3c timestamp asof with ties, tv differs (control)", [
        "DROP TABLE IF EXISTS ts_o", "DROP TABLE IF EXISTS ts_i",
        "CREATE TABLE ts_o (id INT, k INT, ts TIMESTAMP)",
        "CREATE TABLE ts_i (k INT, ts TIMESTAMP, tv INT)",
        "INSERT INTO ts_o VALUES (1, 1, '2024-01-01 03:00:00')",
        "INSERT INTO ts_i VALUES (1, '2024-01-01 02:00:00', 1), (1, '2024-01-01 02:00:00', 2)",
    ], [
        "SELECT ts_o.id, (SELECT ts_i.tv FROM ts_i WHERE ts_i.k = ts_o.k AND ts_i.ts <= ts_o.ts ORDER BY ts_i.ts DESC LIMIT 1) FROM ts_o",
    ])

    # B: nested supported shape from tests/sql_tvf.rs, plus invalid shape.
    case("B nested correlation supported shape", [
        "DROP TABLE IF EXISTS ot2", "DROP TABLE IF EXISTS it2",
        "CREATE TABLE ot2 (id INT, k INT, k2 INT)",
        "CREATE TABLE it2 (id INT, k INT, k2 INT, v INT)",
        "INSERT INTO ot2 VALUES (1, 1, 100), (2, 1, 200), (3, 2, 300)",
        "INSERT INTO it2 VALUES (1, 1, 100, 50), (2, 1, 200, 70), (3, 1, 999, 10)",
    ], [
        "SELECT ot2.id, (SELECT max(i.v) FROM it2 i WHERE i.k = ot2.k AND i.v > (SELECT min(j.v) FROM it2 j WHERE j.k2 = ot2.k2)) FROM ot2 ORDER BY ot2.id",
        "SELECT max((SELECT max(v) FROM it2)) FROM ot2",
        "SELECT ot2.id, (SELECT max(i.v) FROM it2 i WHERE i.k = ot2.k AND i.v > (SELECT min(j.v) FROM it2 j WHERE j.k2 = ot2.k2 AND j.k = i.k)) FROM ot2",
    ])


if __name__ == "__main__":
    main()
