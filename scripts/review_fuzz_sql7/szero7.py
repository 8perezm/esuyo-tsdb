#!/usr/bin/env python3
"""Signed-zero / NaN differential, round-7 review.

Covers literal spellings, storage/read-back, DISTINCT/GROUP BY/UNION/
INTERSECT/EXCEPT, window PARTITION BY and peers, hash/merge joins,
ORDER BY ties, unique-index duplicate keys, COPY / parameter INSERT,
UPDATE, and computed-NaN keys.  Results are structurally encoded so
-0.0, +0.0, NaN and NULL are distinguished.

Usage:
  szero7.py esuyo <bin> <port> <out>
  szero7.py pg    <dsn>  <out>
"""
import math
import os
import struct
import subprocess
import sys
import time

import psycopg

ES_ONLY = set()
Q = []


def q(tag, sql, es_only=False):
    Q.append((tag, sql))
    if es_only:
        ES_ONLY.add(tag)


# --- literal spellings stored and read back -----------------------------------
LITS = [
    ("-0.0", "bare_m00"), ("-0e5", "bare_em5"), ("-0.00", "bare_m000"),
    ("-0.000e-10", "bare_em10"), ("0.0 * -1.0", "mul_neg"),
    ("'-0'::float8", "cast_str"), ("CAST('-0.0' AS float8)", "cast_str2"),
    ("-(0.0)", "neg_paren"), ("-1.0 * 0.0", "mul_m1"),
    ("'-0.0'::float8", "cast_str3"), ("(-0.0::float8)", "paren_cast"),
    ("0.0", "bare_p00"),
]
# PG 18 raises 22003 on this underflow; keep it as a standalone probe.
UNDERFLOW = ("-1e-400", "underflow")
for lit, tag in LITS:
    q("lit." + tag, "SELECT x, x::text AS t FROM zl WHERE id = '%s'" % tag)
q("lit.underflow", "SELECT %s" % UNDERFLOW[0])

# --- DISTINCT / GROUP BY / UNION set ops --------------------------------------
q("set.distinct", "SELECT DISTINCT x FROM z ORDER BY x")
q("set.groupby", "SELECT x, count(*) FROM z GROUP BY x ORDER BY x")
q("set.groupby_2key", "SELECT y, x, count(*) FROM z GROUP BY y, x ORDER BY y, x")
q("set.union", "SELECT x FROM z UNION SELECT x FROM z2 ORDER BY x")
q("set.unionall", "SELECT x FROM z UNION ALL SELECT x FROM z2 ORDER BY x")
q("set.intersect", "SELECT x FROM z INTERSECT SELECT x FROM z2 ORDER BY x")
q("set.except", "SELECT x FROM z EXCEPT SELECT x FROM z2 ORDER BY x")
q("set.intersect_mix", "SELECT x FROM zz INTERSECT SELECT x FROM z ORDER BY x")
q("set.except_mix", "SELECT x FROM z EXCEPT SELECT x FROM zz ORDER BY x")

# --- window partition / peers -------------------------------------------------
q("win.part", "SELECT x, count(*) OVER (PARTITION BY x) FROM z ORDER BY x, id")
q("win.orderby", "SELECT id, x, sum(1) OVER (ORDER BY x) FROM z ORDER BY x, id")
q("win.rank", "SELECT id, x, rank() OVER (ORDER BY x) FROM z ORDER BY x, id")
q("win.dense_rank", "SELECT id, x, dense_rank() OVER (ORDER BY x) FROM z ORDER BY x, id")
q("win.peer_sum", "SELECT id, x, sum(id) OVER (ORDER BY x RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM z ORDER BY x, id")
q("win.part_nan", "SELECT x, count(*) OVER (PARTITION BY x) FROM nz ORDER BY x")

# --- joins on zero/NaN keys ----------------------------------------------------
q("join.hash", "SELECT count(*) FROM z JOIN z2 ON z.x = z2.x")
q("join.hash_using", "SELECT count(*) FROM z JOIN z2 USING (x)")
q("join.left", "SELECT count(z2.x) FROM z LEFT JOIN z2 ON z.x = z2.x")
q("join.nan_hash", "SELECT count(*) FROM nz JOIN nz2 ON nz.x = nz2.x")
q("join.cross_cmp", "SELECT count(*) FROM z, z2 WHERE z.x = z2.x")
q("join.es_asof", "SELECT count(*) FROM z ASOF JOIN z2 ON (z.id = z2.id)", es_only=True)

# --- ORDER BY ties -------------------------------------------------------------
q("ord.asc", "SELECT id, x FROM z ORDER BY x")
q("ord.desc", "SELECT id, x FROM z ORDER BY x DESC")
q("ord.tiebreak", "SELECT id, x FROM z ORDER BY x, id")
q("ord.limit", "SELECT id, x FROM z ORDER BY x LIMIT 3")
q("ord.nan_last", "SELECT id, x FROM nz ORDER BY x")

# --- computed NaN keys ---------------------------------------------------------
q("nan.distinct", "SELECT DISTINCT x FROM nz ORDER BY x")
q("nan.groupby", "SELECT x, count(*) FROM nz GROUP BY x ORDER BY x")
q("nan.union", "SELECT x FROM nz UNION SELECT x FROM nz2 ORDER BY x")
q("nan.join", "SELECT count(*) FROM nz a JOIN nz b ON a.x = b.x")
q("nan.window_order", "SELECT id, sum(1) OVER (ORDER BY x) FROM nz ORDER BY x, id")

# --- unique index duplicate-key ------------------------------------------------
q("idx.create", "CREATE UNIQUE INDEX uz ON z(x)")
q("idx.dup_pos_then_neg", "INSERT INTO z(id,x,y) VALUES (101, '0'::float8, 1)")
q("idx.dup_neg_then_pos", "INSERT INTO z(id,x,y) VALUES (102, '-0'::float8, 1)")
q("idx.drop", "DROP INDEX uz")

# --- COPY / parameter protocol -------------------------------------------------
q("copy.into", "COPY zc FROM STDIN")
q("copy.from", "SELECT id, x FROM zc ORDER BY id")
q("param.insert", "INSERT INTO zp(id,x) VALUES (%s, %s)")
q("param.select", "SELECT id, x FROM zp ORDER BY id")

# --- UPDATE --------------------------------------------------------------------
q("upd.bare", "UPDATE z SET x = -0.0 WHERE id = 1")
q("upd.cast", "UPDATE z SET x = '-0'::float8 WHERE id = 2")
q("upd.read", "SELECT id, x FROM z WHERE id IN (1,2) ORDER BY id")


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


def run(cur, sql, tag, dsn):
    try:
        if tag == "copy.into":
            # Text-format COPY of +0, -0, NaN, Inf via the wire protocol.
            data = b"1\t0\n2\t-0\n3\tNaN\n4\tInfinity\n5\t-0.0\n"
            with cur.copy(sql) as cp:
                cp.write(data)
            return "OK"
        if tag == "param.insert":
            cur.executemany(sql, [(1, 0.0), (2, -0.0), (3, float("nan")),
                                  (4, float("inf")), (5, -0.0)])
            return "OK"
        cur.execute(sql)
        try:
            rows = cur.fetchall()
        except Exception:
            return "OK" if sql.lstrip().upper().startswith(("INSERT", "UPDATE", "CREATE", "DROP", "COPY")) else ""
        return ";".join("|".join(enc(c) for c in r) for r in rows)
    except Exception as e:
        state = getattr(e, "sqlstate", None) or type(e).__name__
        return "ERR:" + str(state)


def setup(cur):
    # z: a mix of +0, -0 (stored via string cast), Inf, finite, NULL.
    cur.execute("DROP TABLE IF EXISTS z")
    cur.execute("CREATE TABLE z(id int, x float8, y int)")
    cur.execute("INSERT INTO z VALUES "
                "(1,'-0'::float8,1),(2,'0'::float8,1),(3,1.0,1),(4,-1.0,1),"
                "(5,NULL,1),(6,'Infinity'::float8,1),(7,2.0,2)")
    cur.execute("DROP TABLE IF EXISTS z2")
    cur.execute("CREATE TABLE z2(id int, x float8)")
    cur.execute("INSERT INTO z2 VALUES (1,'0'::float8),(2,'-0'::float8),(3,1.0),(4,'NaN'::float8)")
    cur.execute("DROP TABLE IF EXISTS zz")
    cur.execute("CREATE TABLE zz(id int, x float8)")
    cur.execute("INSERT INTO zz VALUES (1,'-0'::float8),(2,'0'::float8),(3,5.0)")
    # Computed NaN only (stored NaN is NULL on the esuyo read path, an
    # accepted parity deviation, so it cannot be used for key tests).
    cur.execute("DROP TABLE IF EXISTS nz")
    cur.execute("CREATE TABLE nz(id int, x float8)")
    cur.execute("INSERT INTO nz SELECT 1, 'Infinity'::float8 - 'Infinity'::float8 UNION ALL "
                "SELECT 2, 0.0 * 'Infinity'::float8 UNION ALL SELECT 3, 1.0")
    cur.execute("DROP TABLE IF EXISTS nz2")
    cur.execute("CREATE TABLE nz2(id int, x float8)")
    cur.execute("INSERT INTO nz2 SELECT 1, 'Infinity'::float8 - 'Infinity'::float8 UNION ALL "
                "SELECT 2, -0.0 UNION ALL SELECT 3, 2.0")
    # Literal-spelling table.
    cur.execute("DROP TABLE IF EXISTS zl")
    cur.execute("CREATE TABLE zl(id text, x float8)")
    for lit, tag in LITS:
        cur.execute("INSERT INTO zl(id,x) VALUES ('%s', %s)" % (tag, lit))
    for t in ("zc", "zp"):
        cur.execute("DROP TABLE IF EXISTS %s" % t)
        if t == "zc":
            cur.execute("CREATE TABLE zc(id int, x float8)")
        else:
            cur.execute("CREATE TABLE zp(id int, x float8)")


def main():
    mode = sys.argv[1]
    proc = None
    if mode == "esuyo":
        binary, port, out = sys.argv[2], int(sys.argv[3]), sys.argv[4]
        logdir = os.environ.get("GMLOGDIR", "/tmp")
        log = open(os.path.join(logdir, "sz-%d.log" % port), "ab")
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
                if proc is None: raise
                time.sleep(0.2)
        if conn is None: raise RuntimeError("server not ready")
        cur = conn.cursor()
        setup(cur)
        with open(out, "w") as f:
            for tag, sql in Q:
                res = run(cur, sql, tag, dsn)
                f.write("%s\t%s\t%s\n" % (tag, sql, res))
        print("WROTE %d -> %s" % (len(Q), out))
    finally:
        if proc is not None:
            try:
                proc.terminate(); proc.wait(timeout=10)
            except Exception:
                try: proc.kill()
                except Exception: pass


if __name__ == "__main__":
    main()
