#!/usr/bin/env python3
"""Round-6 differential: float/numeric division-by-zero deferral (F-5-1).

Same deterministic query list against PostgreSQL 18.7 (C locale) or an
esuyo binary.  Every shape filters, guards (CASE / COALESCE / NULLIF /
FILTER), joins, windows, groups or samples a division that would be a
22012 error on some row that does NOT execute, plus the unfiltered
controls that must error.  `esuyoonly` shapes (SAMPLE BY, float `%`)
are esuyo extensions: PostgreSQL reports 42883 there by design.

Usage:
  divzero6.py esuyo <bin> <port> <out>
  divzero6.py pg    <dsn>  <out>
"""
import math
import struct
import subprocess
import sys
import time

import psycopg

QUERIES = [
    ("scalar.f1_f0", "SELECT 1.0::float8 / 0.0::float8"),
    ("scalar.f0_f0", "SELECT 0.0::float8 / 0.0::float8"),
    ("scalar.fnan_f0", "SELECT 'NaN'::float8 / 0.0::float8"),
    ("scalar.fnull_f0", "SELECT NULL::float8 / 0.0::float8"),
    ("scalar.finf_f0", "SELECT 'Infinity'::float8 / 0.0::float8"),
    ("scalar.f1_fm0", "SELECT 1.0::float8 / -0.0::float8"),
    ("scalar.num_1_0", "SELECT 1.0 / 0.0"),
    ("scalar.num_0_0", "SELECT 0.0 / 0.0"),
    ("scalar.num_nan_0", "SELECT 'NaN'::numeric / 0::numeric"),
    ("scalar.num_null_0", "SELECT NULL::numeric / 0::numeric"),
    ("scalar.int_1_0", "SELECT 1 / 0"),
    ("scalar.int_1_f0", "SELECT 1 / 0.0"),
    ("scalar.mod_f0", "SELECT 1.0::float8 % 0.0::float8"),  # esuyoonly
    ("where.id1", "SELECT a/b FROM p WHERE id = 1 ORDER BY id"),
    ("where.id3_nan", "SELECT a/b FROM p WHERE id = 3 ORDER BY id"),
    ("where.id4_null", "SELECT a/b FROM p WHERE id = 4 ORDER BY id"),
    ("where.id5_inf", "SELECT a/b FROM p WHERE id = 5 ORDER BY id"),
    ("where.id6_err", "SELECT a/b FROM p WHERE id = 6 ORDER BY id"),
    ("where.b_ne_0", "SELECT id, a/b FROM p WHERE b <> 0 ORDER BY id"),
    ("where.b_ne_0_count", "SELECT count(*) FROM p WHERE b <> 0"),
    ("scan.all_err", "SELECT id, a/b FROM p ORDER BY id"),
    ("pred.all_err", "SELECT count(*) FROM p WHERE a/b > 1"),
    ("pred.guarded_and", "SELECT count(*) FROM p WHERE b <> 0 AND a/b > 1"),
    ("case.guard", "SELECT id, CASE WHEN b <> 0 THEN a/b ELSE -1.0::float8 END FROM p ORDER BY id"),
    ("case.once", "SELECT id, CASE WHEN id = 1 THEN a/b ELSE 0.0::float8 END FROM p ORDER BY id"),
    ("nullif.guard", "SELECT id, a/NULLIF(b, 0.0::float8) FROM p ORDER BY id"),
    ("coalesce.first_err", "SELECT coalesce(a/b, -99.0::float8) FROM p WHERE id = 1"),
    ("coalesce.first_err_all", "SELECT coalesce(a/b, -99.0::float8) FROM p ORDER BY id"),
    ("coalesce.lazy", "SELECT coalesce(a, a/b) FROM p WHERE id = 2"),
    ("coalesce.lazy_null", "SELECT coalesce(a, a/b) FROM p WHERE id = 4"),
    ("agg.sum_filtered", "SELECT sum(a/b) FROM p WHERE b <> 0"),
    ("agg.sum_id1", "SELECT sum(a/b) FROM p WHERE id = 1"),
    ("agg.sum_filter", "SELECT sum(a/b) FILTER (WHERE b <> 0) FROM p"),
    ("agg.sum_filter_id1", "SELECT sum(a/b) FILTER (WHERE id = 1) FROM p"),
    ("agg.count_filtered", "SELECT count(a/b) FROM p WHERE id = 1"),
    ("agg.sum_all_err", "SELECT sum(a/b) FROM p"),
    ("group.filtered", "SELECT a/b AS k, count(*) FROM p WHERE b <> 0 GROUP BY k ORDER BY k"),
    ("group.all_err", "SELECT a/b AS k, count(*) FROM p GROUP BY k ORDER BY k"),
    ("group.having", "SELECT count(*) FROM (SELECT 1 AS x FROM p WHERE b <> 0 GROUP BY b HAVING sum(a/b) > 0) g"),
    ("orderby.filtered", "SELECT id FROM p WHERE id = 1 ORDER BY a/b"),
    ("orderby.all_err", "SELECT id FROM p ORDER BY a/b"),
    ("orderby.limit", "SELECT id FROM p WHERE b <> 0 ORDER BY a/b DESC LIMIT 1"),
    ("distinct.filtered", "SELECT DISTINCT a/b AS k FROM p WHERE b <> 0 ORDER BY k"),
    ("window.filtered", "SELECT id, sum(a/b) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM p WHERE b <> 0 ORDER BY id"),
    ("window.all_err", "SELECT id, sum(a/b) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM p ORDER BY id"),
    ("sampleby.filtered", "SELECT ts, sum(a/b) FROM sb WHERE b <> 0 SAMPLE BY 1h ORDER BY ts"),  # esuyoonly
    ("sampleby.all_err", "SELECT ts, sum(a/b) FROM sb SAMPLE BY 1h ORDER BY ts"),  # esuyoonly
    ("subquery.filtered", "SELECT k FROM (SELECT a/b AS k FROM p WHERE id = 1) q"),
    ("subquery.all_err", "SELECT k FROM (SELECT a/b AS k FROM p) q"),
    ("cte.filtered", "WITH t AS (SELECT a/b AS k FROM p WHERE b <> 0) SELECT count(*), sum(k) FROM t"),
    ("join.on_err", "SELECT count(*) FROM p JOIN q ON p.id = q.id AND p.a/p.b > 1"),
    ("join.on_filtered", "SELECT count(*) FROM (SELECT * FROM p WHERE b <> 0) p JOIN q ON p.id = q.id AND p.a/p.b > 1"),
    ("join.on_key", "SELECT count(*) FROM p JOIN q ON p.a/q.x > 1 WHERE p.id = 1"),
    ("numeric.where_id1", "SELECT a/b FROM nn WHERE id = 1"),
    ("numeric.where_guard", "SELECT id, a/b FROM nn WHERE b <> 0 ORDER BY id"),
    ("numeric.all_err", "SELECT id, a/b FROM nn ORDER BY id"),
    ("insert.filtered", "INSERT INTO dst SELECT id, a/b FROM p WHERE id = 1"),
    ("insert.all_err", "INSERT INTO dst SELECT id, a/b FROM p"),
    ("dst.after", "SELECT id, v FROM dst ORDER BY id"),
]

ESUYO_ONLY = {"scalar.mod_f0", "sampleby.filtered", "sampleby.all_err"}


def enc(v):
    if v is None:
        return "N"
    if isinstance(v, bool):
        return "T" if v else "F"
    if isinstance(v, int):
        return "I" + str(v)
    if isinstance(v, float):
        if math.isnan(v):
            return "NaN"
        if math.isinf(v):
            return "Inf" if v > 0 else "-Inf"
        if v == 0.0 and math.copysign(1.0, v) < 0:
            return "-0"
        return "F" + struct.pack(">d", v).hex()
    return "S" + str(v)


def run(cur, sql):
    try:
        cur.execute(sql)
        try:
            rows = cur.fetchall()
        except Exception:
            # INSERT ... SELECT: no result set to fetch; success.
            return "OK" if sql.lstrip().upper().startswith("INSERT") else ""
        return ";".join("|".join(enc(c) for c in r) for r in rows)
    except Exception as e:
        state = getattr(e, "sqlstate", None) or type(e).__name__
        try:
            cur.connection.rollback()
        except Exception:
            pass
        return "ERR:" + str(state)


def setup(cur):
    cur.execute("DROP TABLE IF EXISTS p")
    cur.execute("CREATE TABLE p(id int, a float8, b float8)")
    cur.execute("INSERT INTO p VALUES "
                "(1,10.0,2.0),(2,9.0,0.0),(3,'NaN'::float8,0.0),(4,NULL,0.0),"
                "(5,'Infinity'::float8,3.0),(6,-8.0,0.0),(7,4.0,-2.0)")
    cur.execute("DROP TABLE IF EXISTS q")
    cur.execute("CREATE TABLE q(id int, x float8)")
    cur.execute("INSERT INTO q VALUES (1,2.0),(2,0.0),(5,1.0)")
    cur.execute("DROP TABLE IF EXISTS nn")
    cur.execute("CREATE TABLE nn(id int, a numeric, b numeric)")
    cur.execute("INSERT INTO nn VALUES (1,10,2),(2,9,0),(3,NULL,0)")
    cur.execute("DROP TABLE IF EXISTS sb")
    cur.execute("CREATE TABLE sb(ts timestamp, a float8, b float8)")
    cur.execute("INSERT INTO sb VALUES "
                "('2026-01-01 00:00', 10.0, 2.0), ('2026-01-01 01:00', 9.0, 0.0), "
                "('2026-01-01 02:00', 8.0, 2.0)")
    reset_dst(cur)


def reset_dst(cur):
    cur.execute("DROP TABLE IF EXISTS dst")
    cur.execute("CREATE TABLE dst(id int, v float8)")


def main():
    mode = sys.argv[1]
    proc = None
    if mode == "esuyo":
        binary, port, out = sys.argv[2], int(sys.argv[3]), sys.argv[4]
        logname = "/dev/shm/dz6-%d.log" % port
        log = open(logname, "ab")
        proc = subprocess.Popen(
            [binary, "--data-dir", ":memory:", "--listen", "127.0.0.1:%d" % port,
             "--auth", "trust", "--user", "esuyo"],
            stdout=log, stderr=log, stdin=subprocess.DEVNULL)
        dsn = "host=127.0.0.1 port=%d dbname=esuyo user=esuyo" % port
    else:
        dsn, out = sys.argv[2], sys.argv[3]
    try:
        conn = None
        for _ in range(300):
            try:
                conn = psycopg.connect(dsn, autocommit=True, connect_timeout=2)
                conn.cursor().execute("SELECT 1")
                break
            except Exception:
                if proc is None:
                    raise
                time.sleep(0.2)
        if conn is None:
            raise RuntimeError("server not ready")
        cur = conn.cursor()
        setup(cur)
        with open(out, "w") as f:
            for tag, sql in QUERIES:
                if tag.startswith("insert."):
                    reset_dst(cur)
                res = run(cur, sql)
                f.write("%s\t%s\t%s\n" % (tag, sql, res))
        print("WROTE %d -> %s" % (len(QUERIES), out))
    finally:
        if proc is not None:
            try:
                proc.terminate()
                proc.wait(timeout=10)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass


if __name__ == "__main__":
    main()
