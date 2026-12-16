"""Small compatibility probe: run each statement on both servers."""
from __future__ import annotations
import sys
import psycopg

PG = "host=127.0.0.1 port=19900 dbname=postgres user=miguel"
ES = "host=127.0.0.1 port=19910 dbname=esuyo user=esuyo"

STMTS = [
    "DROP TABLE IF EXISTS zz",
    "DROP VIEW IF EXISTS zzv",
    "CREATE TABLE zz (id INT, k INT, ks TEXT, v INT, tv INT, d DOUBLE PRECISION, n NUMERIC(18,4), ts TIMESTAMP, atz TIMESTAMPTZ, lo INT, hi INT)",
    "INSERT INTO zz VALUES (1, NULL, NULL, NULL, 2, NULL, NULL, '2024-01-01 00:00:00', '2024-01-01 00:00:00+00', 1, 2), (2, 1, 'a', 5, 4, 1.5, 1.0000, '2024-01-01 00:00:00', '2024-01-01 01:00:00+00', 2, 3)",
    "SELECT id, k, ks, v, tv, d, n, ts, atz FROM zz ORDER BY id",
    "SELECT count(*), count(v), sum(v), avg(v), max(v), min(d), max(n) FROM zz",
    "SELECT string_agg(ks, ',') FROM zz",
    "SELECT array_agg(v ORDER BY v) FROM zz",
    "SELECT id, v = ANY (ARRAY[1,5]) FROM zz ORDER BY id",
    "SELECT id, v = ANY (ARRAY[]::int[]) FROM zz ORDER BY id",
    "SELECT id, v <> ALL (ARRAY[NULL,5]) FROM zz ORDER BY id",
    "CREATE VIEW zzv AS SELECT * FROM zz",
    "SELECT count(*) FROM zzv",
    "WITH w AS (SELECT * FROM zz) SELECT count(*) FROM w",
    "SELECT zz.id, (SELECT max(z.v) FROM zz z WHERE z.k = zz.k) FROM zz ORDER BY zz.id",
    "SELECT zz.id, s.v FROM zz, LATERAL (SELECT z.v FROM zz z WHERE z.k = zz.k) s ORDER BY zz.id, s.v",
    "SELECT zz.id, (SELECT z.tv FROM zz z WHERE z.k = zz.k AND z.ts <= zz.ts ORDER BY z.ts DESC LIMIT 1) FROM zz ORDER BY zz.id",
    "SELECT zz.id, (SELECT z.tv FROM zz z WHERE z.k = zz.k AND z.atz <= zz.atz ORDER BY z.atz DESC LIMIT 1) FROM zz ORDER BY zz.id",
    "SELECT zz.id, zz.v IN (SELECT z.v FROM zz z WHERE z.k = zz.k) FROM zz ORDER BY zz.id",
    "SELECT zz.id, zz.v > ALL (SELECT z.v FROM zz z WHERE z.k = zz.k) FROM zz ORDER BY zz.id",
    "SELECT zz.k, count(*) FROM zz GROUP BY zz.k HAVING (SELECT max(z.v) FROM zz z WHERE z.k = zz.k) > 5 ORDER BY zz.k",
    "UPDATE zz SET v = 1",
    "DELETE FROM zz WHERE v = 1",
]


def run(cur, sql):
    try:
        cur.execute(sql)
        if cur.description is None:
            return ("OK", [])
        return ("OK", [tuple(r) for r in cur.fetchall()][:10])
    except Exception as e:
        st = getattr(e, "sqlstate", None)
        return ("ERR", f"{st}: {str(e).splitlines()[0][:120]}")


def main():
    pg = psycopg.connect(PG, autocommit=True)
    es = psycopg.connect(ES, autocommit=True)
    for sql in STMTS:
        a = run(pg.cursor(), sql)
        b = run(es.cursor(), sql)
        mark = "  " if a[0] == b[0] and a[1] == b[1] else "!!"
        print(f"{mark} {sql[:75]}")
        print(f"    PG  {a}")
        print(f"    ES  {b}")
    pg.close(); es.close()


if __name__ == "__main__":
    main()
