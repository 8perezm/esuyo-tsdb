#!/usr/bin/env python3
"""Focused probes: UNION zero representative, unique index -0/+0,
GROUP BY/DISTINCT zero representative, COPY/binary sign preservation.
"""
import math, struct, subprocess, sys, time
import psycopg

PROBES = [
    ("union_neg_then_pos", "SELECT '-0'::float8 UNION SELECT '0'::float8"),
    ("union_pos_then_neg", "SELECT '0'::float8 UNION SELECT '-0'::float8"),
    ("unionall_order", "SELECT '-0'::float8 UNION ALL SELECT '0'::float8"),
    ("distinct_vals", "SELECT DISTINCT x FROM (VALUES ('-0'::float8),('0'::float8)) v(x)"),
    ("group_vals", "SELECT x, count(*) FROM (VALUES ('-0'::float8),('0'::float8)) v(x) GROUP BY x"),
    ("case_zero", "SELECT CASE WHEN '-0'::float8 = '0'::float8 THEN '-0'::float8 ELSE 1 END"),
    ("idx_create", "CREATE UNIQUE INDEX ui ON zi(x)"),
    ("idx_insert_neg", "INSERT INTO zi VALUES (1, '-0'::float8)"),
    ("idx_insert_pos", "INSERT INTO zi VALUES (2, '0'::float8)"),
    ("idx_insert_bare", "INSERT INTO zi VALUES (3, -0.0)"),
    ("idx_read", "SELECT id, x FROM zi ORDER BY id"),
    ("bare_cast", "SELECT -0.0, (-0.0)::float8, '-0'::float8, -0e5, -(0.0)"),
]


def enc(v):
    if v is None: return "N"
    if isinstance(v, bool): return "T" if v else "F"
    if isinstance(v, int): return "I" + str(v)
    if isinstance(v, float):
        if math.isnan(v): return "NaN"
        if math.isinf(v): return "Inf" if v > 0 else "-Inf"
        if v == 0.0 and math.copysign(1.0, v) < 0: return "-0"
        return "F" + struct.pack(">d", v).hex()
    return "S" + str(v)


def run(cur, sql):
    try:
        cur.execute(sql)
        try: rows = cur.fetchall()
        except Exception: return "OK"
        return ";".join("|".join(enc(c) for c in r) for r in rows)
    except Exception as e:
        return "ERR:" + str(getattr(e, "sqlstate", None) or type(e).__name__)


def main():
    mode = sys.argv[1]
    proc = None
    if mode == "esuyo":
        binary, port, out = sys.argv[2], int(sys.argv[3]), sys.argv[4]
        proc = subprocess.Popen([binary, "--data-dir", ":memory:", "--listen",
                                 "127.0.0.1:%d" % port, "--auth", "trust",
                                 "--user", "esuyo"],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                stdin=subprocess.DEVNULL)
        dsn = "host=127.0.0.1 port=%d dbname=esuyo user=esuyo" % port
    else:
        dsn, out = sys.argv[2], sys.argv[3]
    try:
        conn = None
        for _ in range(300):
            try:
                conn = psycopg.connect(dsn, autocommit=True, connect_timeout=2)
                conn.cursor().execute("SELECT 1"); break
            except Exception:
                if proc is None: raise
                time.sleep(0.2)
        cur = conn.cursor()
        cur.execute("DROP TABLE IF EXISTS zi")
        cur.execute("CREATE TABLE zi(id int, x float8)")
        with open(out, "w") as f:
            for tag, sql in PROBES:
                f.write("%s\t%s\n" % (tag, run(cur, sql)))
        print("WROTE", len(PROBES), "->", out)
    finally:
        if proc is not None:
            try: proc.terminate(); proc.wait(timeout=10)
            except Exception:
                try: proc.kill()
                except Exception: pass


if __name__ == "__main__":
    main()
