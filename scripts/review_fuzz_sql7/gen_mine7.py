#!/usr/bin/env python3
"""20,000-query signed-zero / NaN differential, seed from argv.

Same 12 forms as review round 5's gen_mine.py, but the seed is a CLI
argument so the round-5 seed (777123) and a fresh independent seed can
both be replayed on the FINAL binary.  Logs go under $GMLOGDIR rather
than /dev/shm so the script is safe on the shared server.

Usage:
  gen_mine7.py esuyo <bin> <port> <seed> <out>
  gen_mine7.py pg    <dsn>  <seed> <out>
"""
import math
import os
import random
import struct
import subprocess
import sys
import time

import psycopg

NQUERIES = 20_000
CONSTS = [
    ("0.0::float8", "zp"), ("-0.0::float8", "zm"),
    ("1.0::float8", "one"), ("-1.0::float8", "mone"),
    ("500.0::float8", "f500"), ("0.1::float8", "p1"),
    ("'Infinity'::float8", "pinf"), ("'-Infinity'::float8", "minf"),
    ("'NaN'::float8", "nan"), ("1e16::float8", "big"),
    ("5e-324::float8", "denorm"), ("NULL::float8", "null"),
    ("4503599627370496.0::float8", "pow2"), ("-2.5::float8", "m25"),
]
OPS = ["=", "<>", "<", "<=", ">", ">="]
FORMS = 12
PER_VARIANT = len(CONSTS) * len(OPS) * 2 * FORMS

SEED = 777123


def rows_for(variant):
    rnd = random.Random(SEED + variant)
    rows = [(i + 1, repr(rnd.uniform(-1000, 1000))) for i in range(44)]
    rows += [(45, "1e16"), (46, "-1e16"), (47, "4503599627370496.0")]
    rows += [(48, "'Infinity'::float8"), (49, "'-Infinity'::float8"),
             (50, "NULL"), (51, "-0.0"), (52, "0.0")]
    return rows


def queries():
    n = 0
    for variant in range((NQUERIES // PER_VARIANT) + 2):
        for ci, (clit, ctag) in enumerate(CONSTS):
            other = CONSTS[(ci + 5) % len(CONSTS)][0]
            for oi, op in enumerate(OPS):
                for side in (0, 1):
                    cond = f"x {op} {clit}" if side == 0 else f"{clit} {op} x"
                    condq = f"z {op} {clit}" if side == 0 else f"{clit} {op} z"
                    sq = f"(SELECT id, x AS z FROM t UNION ALL SELECT 9001, 'Infinity'::float8 - 'Infinity'::float8 UNION ALL SELECT 9002, 'Infinity'::float8 * 0.0) q"
                    base = f"v{variant} c{ci} o{oi} s{side}"
                    yield (base + " f0", f"SELECT id FROM t WHERE {cond} ORDER BY id")
                    n += 1
                    if n >= NQUERIES: return
                    yield (base + " f1", f"SELECT id FROM {sq} WHERE {condq} ORDER BY id")
                    n += 1
                    if n >= NQUERIES: return
                    yield (base + " f2", f"SELECT count(*) FROM t WHERE {cond}")
                    n += 1
                    if n >= NQUERIES: return
                    yield (base + " f3", f"SELECT id FROM t WHERE x BETWEEN {clit} AND {other} ORDER BY id")
                    n += 1
                    if n >= NQUERIES: return
                    yield (base + " f4", f"SELECT id FROM t WHERE x IN ({clit}, {other}, 'NaN'::float8) ORDER BY id")
                    n += 1
                    if n >= NQUERIES: return
                    yield (base + " f5", f"SELECT id, CASE WHEN {cond} THEN 1 ELSE 0 END AS k FROM t ORDER BY id")
                    n += 1
                    if n >= NQUERIES: return
                    yield (base + " f6", f"SELECT id, coalesce(({cond}), false) AS k FROM t ORDER BY id")
                    n += 1
                    if n >= NQUERIES: return
                    yield (base + " f7", f"SELECT x, count(*) FROM t WHERE {cond} GROUP BY x ORDER BY x")
                    n += 1
                    if n >= NQUERIES: return
                    yield (base + " f8", f"SELECT id FROM t WHERE {cond} ORDER BY x, id")
                    n += 1
                    if n >= NQUERIES: return
                    yield (base + " f9", f"SELECT DISTINCT x FROM t WHERE {cond} ORDER BY x")
                    n += 1
                    if n >= NQUERIES: return
                    yield (base + " f10", f"SELECT id, sum(x) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS s FROM t WHERE {cond} ORDER BY id")
                    n += 1
                    if n >= NQUERIES: return
                    yield (base + " f11", f"SELECT count(*), coalesce(sum(id), 0) FROM {sq} WHERE x + 0.0 {op} {clit}" if side == 0 else f"SELECT count(*), coalesce(sum(id), 0) FROM {sq} WHERE {clit} {op} x + 0.0")
                    n += 1
                    if n >= NQUERIES: return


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
        rows = cur.fetchall()
        return ";".join("|".join(enc(c) for c in r) for r in rows)
    except Exception as e:
        state = getattr(e, "sqlstate", None) or type(e).__name__
        return "ERR:" + str(state)


def main():
    global SEED
    mode = sys.argv[1]
    if mode == "esuyo":
        binary, port, seed, out = sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
        SEED = seed
        logdir = os.environ.get("GMLOGDIR", "/tmp")
        log = open(os.path.join(logdir, "gm7-%d.log" % port), "ab")
        proc = subprocess.Popen(
            [binary, "--data-dir", ":memory:", "--listen", "127.0.0.1:%d" % port,
             "--auth", "trust", "--user", "esuyo"],
            stdout=log, stderr=log, stdin=subprocess.DEVNULL)
        dsn = "host=127.0.0.1 port=%d dbname=esuyo user=esuyo" % port
    else:
        dsn, seed, out = sys.argv[2], int(sys.argv[3]), sys.argv[4]
        SEED = seed
        proc = None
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
        seq = 0
        with open(out, "w") as f:
            last_variant = -1
            for sig, sql in queries():
                v = int(sig[1:sig.index(" ")])
                if v != last_variant:
                    last_variant = v
                    cur.execute("DROP TABLE IF EXISTS t")
                    cur.execute("CREATE TABLE t(id INT, x float8)")
                    vals = ",".join("(%s,%s)" % (i, lit) for i, lit in rows_for(v))
                    cur.execute("INSERT INTO t VALUES " + vals)
                res = run(cur, sql)
                f.write("%d %s %s\n" % (seq, sig, res))
                seq += 1
        print("WROTE %d -> %s" % (seq, out))
    finally:
        if proc is not None:
            try:
                proc.terminate(); proc.wait(timeout=10)
            except Exception:
                try: proc.kill()
                except Exception: pass


if __name__ == "__main__":
    main()
