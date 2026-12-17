#!/usr/bin/env python3
"""Enumerate every float/numeric division path and record canonical results.

Runs the SAME deterministic query list against a PostgreSQL 18.7 oracle or an
esuyo binary.  Paths covered: scalar literals (float8 / bare numeric / integer
/ NULL / NaN / +-Inf / -0.0), slice kernel scans, aggregate expressions
sum(a/b), filters WHERE a/b > 1, GROUP BY / ORDER BY / DISTINCT a/b,
INSERT..SELECT, window sums, SAMPLE BY, and the typed float-over-numeric
kernel (bigint * 1.0 / (bigint+bigint)).

Usage:
  divzero.py esuyo <bin> <port> <out>
  divzero.py pg    <dsn>  <out>
"""
import math
import struct
import subprocess
import sys
import time

import psycopg

# (literal, tag)
A = [
    ("1.0::float8", "f1"), ("-1.0::float8", "fm1"),
    ("0.0::float8", "f0"), ("-0.0::float8", "fm0"),
    ("'NaN'::float8", "fNaN"), ("'Infinity'::float8", "fInf"),
    ("'-Infinity'::float8", "fmInf"), ("NULL::float8", "fNULL"),
    ("1", "i1"), ("0", "i0"), ("-1", "im1"),
    ("1.0", "n1"), ("0.0", "n0"), ("-0.0", "nm0"),
    ("1::numeric", "num1"), ("0::numeric", "num0"),
]
MOD = ("f1", "fm1", "f0", "fm0", "fNaN", "fInf", "fmInf", "fNULL", "i1", "i0")


def all_queries():
    q = []
    # --- 1. scalar literals: a / b, and a % b for the smaller pool
    d = {t: s for s, t in A}
    for ai, (_, at) in enumerate(A):
        for bi, (_, bt) in enumerate(A):
            q.append(("scalar.div.%s.%s" % (at, bt),
                      "SELECT (%s) / (%s)" % (A[ai][0], A[bi][0])))
    for at in MOD:
        for bt in MOD:
            q.append(("scalar.mod.%s.%s" % (at, bt),
                      "SELECT (%s) %% (%s)" % (d[at], d[bt])))
    # --- 2. explicit spelling distinctions
    for expr, tag in [
        ("1::float8 / 0::float8", "float_f0"),
        ("1::float8 / 0.0::float8", "float_f00"),
        ("1 / 0", "int_int"),
        ("1.0 / 0.0", "num_num"),
        ("1.0 / 0.0::float8", "num_float"),
        ("1::numeric / 0::numeric", "numeric_numeric"),
        ("0.0::float8 / 0.0::float8", "zero_zero"),
        ("'NaN'::float8 / 0.0::float8", "nan_zero"),
        ("NULL::float8 / 0.0::float8", "null_zero"),
        ("'Infinity'::float8 / 0.0::float8", "inf_zero"),
    ]:
        q.append(("spell." + tag, "SELECT " + expr))
    return q


TABLE_ROWS = [
    (1, "10.0::float8", "2.0::float8"),
    (2, "9.0::float8", "0.0::float8"),      # division by zero row
    (3, "'NaN'::float8", "0.0::float8"),    # NaN/0 -> NaN
    (4, "NULL::float8", "0.0::float8"),
    (5, "'Infinity'::float8", "3.0::float8"),
    (6, "-8.0::float8", "0.0::float8"),
    (7, "4.0::float8", "-2.0::float8"),
]
TABLE_ROWS_SAFE = [r for r in TABLE_ROWS if r[1] not in ("9.0::float8", "-8.0::float8")
                   and r[2] not in ("0.0::float8",)]
TABLE_ROWS_SAFE = [(i + 1, a, b) for i, (_, a, b) in enumerate(TABLE_ROWS_SAFE)]


def table_queries():
    q = []
    # Full slice scans with a zero divisor present: whole query errors.
    q.append(("table.scan_all.div", "SELECT id, a / b FROM p ORDER BY id"))
    q.append(("table.sum_all.div", "SELECT sum(a / b) FROM p"))
    q.append(("table.filter_all.div", "SELECT count(*) FROM p WHERE a / b > 1"))
    q.append(("table.groupby_all.div", "SELECT a / b AS k, count(*) FROM p GROUP BY k ORDER BY k"))
    q.append(("table.orderby_all.div", "SELECT id FROM p ORDER BY a / b"))
    q.append(("table.distinct_all.div", "SELECT DISTINCT a / b AS k FROM p ORDER BY k"))
    q.append(("table.window_all.div",
              "SELECT id, sum(a / b) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM p ORDER BY id"))
    q.append(("table.insert_all.div", "INSERT INTO dst SELECT id, a / b FROM p"))
    # Safe slice scans: real per-row values through the zip kernel.
    q.append(("table.scan_safe.div", "SELECT id, a / b FROM ps ORDER BY id"))
    q.append(("table.sum_safe.div", "SELECT sum(a / b) FROM ps"))
    q.append(("table.filter_safe.div", "SELECT count(*) FROM ps WHERE a / b > 1"))
    q.append(("table.groupby_safe.div", "SELECT a / b AS k, count(*) FROM ps GROUP BY k ORDER BY k"))
    q.append(("table.orderby_safe.div", "SELECT id FROM ps ORDER BY a / b"))
    q.append(("table.distinct_safe.div", "SELECT DISTINCT a / b AS k FROM ps ORDER BY k"))
    q.append(("table.window_safe.div",
              "SELECT id, sum(a / b) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM ps ORDER BY id"))
    q.append(("table.insert_safe.div", "INSERT INTO dst SELECT id, a / b FROM ps"))
    # Per-row isolation (one row at a time) still exercises the table path.
    for rid in range(1, len(TABLE_ROWS) + 1):
        q.append(("table.row%d.div" % rid,
                  "SELECT a / b FROM p WHERE id = %d" % rid))
    # Typed float-over-numeric kernel (bigint operands, implicit decimal 1.0).
    q.append(("typed.div",
              "SELECT (bsz * CAST(1.0 AS double)) / (bsz + asz) FROM q ORDER BY ts"))
    q.append(("typed.div_safe",
              "SELECT (bsz * CAST(1.0 AS double)) / (bsz + 1.0) FROM q ORDER BY ts"))
    # SAMPLE BY with division in the aggregate expression.
    q.append(("sampleby.div",
              "SELECT ts, sum(a / b) FROM sb SAMPLE BY 1h ORDER BY ts"))
    return q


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
        rows = cur.fetchall()
        try:
            cur.execute("SELECT 1")
        except Exception:
            pass
        return ";".join("|".join(enc(c) for c in r) for r in rows)
    except Exception as e:
        state = getattr(e, "sqlstate", None) or type(e).__name__
        try:
            cur.connection.rollback()
        except Exception:
            pass
        try:
            cur.execute("SELECT 1")
        except Exception:
            pass
        return "ERR:" + str(state)


def setup(cur):
    cur.execute("DROP TABLE IF EXISTS p")
    cur.execute("CREATE TABLE p(id int, a float8, b float8)")
    cur.execute("INSERT INTO p VALUES " + ",".join(
        "(%d,%s,%s)" % r for r in TABLE_ROWS))
    cur.execute("DROP TABLE IF EXISTS ps")
    cur.execute("CREATE TABLE ps(id int, a float8, b float8)")
    cur.execute("INSERT INTO ps VALUES " + ",".join(
        "(%d,%s,%s)" % r for r in TABLE_ROWS_SAFE))
    cur.execute("DROP TABLE IF EXISTS dst")
    cur.execute("CREATE TABLE dst(id int, v float8)")
    cur.execute("DROP TABLE IF EXISTS q")
    cur.execute("CREATE TABLE q(ts timestamp, bsz bigint, asz bigint)")
    cur.execute("INSERT INTO q VALUES "
                "('2026-01-01', 10, 30), ('2026-01-02', 3, 1), ('2026-01-03', 0, 0)")
    cur.execute("DROP TABLE IF EXISTS sb")
    cur.execute("CREATE TABLE sb(ts timestamp, a float8, b float8)")
    cur.execute("INSERT INTO sb VALUES "
                "('2026-01-01 00:00', 10.0, 2.0), ('2026-01-01 01:00', 9.0, 0.0), "
                "('2026-01-02 00:00', 'NaN'::float8, 0.0), "
                "('2026-01-02 01:00', 'Infinity'::float8, 3.0)")


def main():
    mode = sys.argv[1]
    proc = None
    if mode == "esuyo":
        binary, port, out = sys.argv[2], int(sys.argv[3]), sys.argv[4]
        log = open("/dev/shm/dz-%d.log" % port, "ab")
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
        qs = all_queries() + table_queries()
        with open(out, "w") as f:
            for sig, sql in qs:
                # dst accumulates rows from each insert probe; reset it.
                if sig.startswith("table.insert"):
                    cur.execute("DROP TABLE IF EXISTS dst")
                    cur.execute("CREATE TABLE dst(id int, v float8)")
                res = run(cur, sql)
                f.write("%s\t%s\t%s\n" % (sig, sql, res))
        print("WROTE %d -> %s" % (len(qs), out))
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
