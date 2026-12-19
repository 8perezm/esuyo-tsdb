#!/usr/bin/env python3
"""Round-5 merge arithmetic differential: float +,-,*,/,% over
finite/Inf/NaN/NULL/-0.0 operands vs PostgreSQL 18.7 (C locale).

Part A: 2000 random literal expressions `SELECT (a) op (b)`.
Part B: 400 operand-pair rows in a table, `SELECT a op b FROM pairs`
        per op (exercises the slice x slice zip_arith kernel).
Results encoded structurally (NULL/NaN/Inf-sign/zero-sign/finite bits),
errors as ERR. Output one line per result; files compared byte-wise.

Usage: arith5.py esuyo <bin> <port> <out> | arith5.py pg <dsn> <out>
"""
import math, random, struct, subprocess, sys, time
import psycopg

MODE = sys.argv[1]
POOL = [
    ("0.0::float8", 0.0), ("(-0.0)::float8", -0.0), ("1.5::float8", 1.5),
    ("-2.25::float8", -2.25), ("500.0::float8", 500.0),
    ("123456789.0::float8", 123456789.0), ("1e308::float8", 1e308),
    ("-1e308::float8", -1e308), ("5e-324::float8", 5e-324),
    ("2.5e-10::float8", 2.5e-10),
    ("'Infinity'::float8", math.inf), ("'-Infinity'::float8", -math.inf),
    ("'NaN'::float8", math.nan), ("NULL::float8", None),
]
OPS = ["+", "-", "*", "/", "%"]
rng = random.Random(20261216)
CASES_A = [(rng.randrange(len(POOL)), rng.randrange(len(POOL)), rng.randrange(len(OPS)))
           for _ in range(2000)]
CASES_B = [(rng.randrange(len(POOL)), rng.randrange(len(POOL))) for _ in range(400)]


def enc(v):
    if v is None:
        return "NULL"
    if not isinstance(v, float):
        return "DEC:" + str(v)
    if math.isnan(v):
        return "NaN"
    if math.isinf(v):
        return "Inf" if v > 0 else "-Inf"
    if v == 0.0:
        return "-0" if math.copysign(1.0, v) < 0 else "0"
    return "bits:" + struct.pack(">d", v).hex()


def run(cur, sql):
    try:
        cur.execute(sql)
        rows = cur.fetchall()
        cur.execute("SELECT 1")  # resync check after any error-free path
        return [enc(r[0]) for r in rows]
    except Exception:
        try:
            cur.connection.rollback()
        except Exception:
            pass
        return ["ERR"]


def main():
    proc = None
    if MODE == "esuyo":
        binp, port, out = sys.argv[2], int(sys.argv[3]), sys.argv[4]
        log = open("/tmp/arith5-es.log", "ab")
        proc = subprocess.Popen([binp, "--data-dir", ":memory:", "--listen",
                                 f"127.0.0.1:{port}", "--auth", "trust",
                                 "--user", "esuyo"],
                                stdout=log, stderr=log, stdin=subprocess.DEVNULL)
        conn = None
        for _ in range(300):
            try:
                conn = psycopg.connect(
                    f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo",
                    autocommit=True, connect_timeout=2)
                conn.cursor().execute("SELECT 1")
                break
            except Exception:
                time.sleep(0.2)
        if conn is None:
            raise RuntimeError("esuyo not ready")
    else:
        dsn, out = sys.argv[2], sys.argv[3]
        conn = psycopg.connect(dsn, autocommit=True, connect_timeout=5)
    try:
        cur = conn.cursor()
        lines = []
        for i, (ai, bi, oi) in enumerate(CASES_A):
            a, b, op = POOL[ai][0], POOL[bi][0], OPS[oi]
            r = run(cur, f"SELECT ({a}) {op} ({b})")
            lines.append(f"A{i} {op} {a} {b} {r[0]}")
        cur.execute("DROP TABLE IF EXISTS pairs")
        cur.execute("CREATE TABLE pairs(id int, a float8, b float8)")
        vals = ",".join(f"({i},{POOL[a][0]},{POOL[b][0]})"
                        for i, (a, b) in enumerate(CASES_B))
        cur.execute(f"INSERT INTO pairs VALUES {vals}")
        for op in OPS:
            try:
                cur.execute(f"SELECT a {op} b FROM pairs ORDER BY id")
                rows = [enc(r[0]) for r in cur.fetchall()]
            except Exception:
                try:
                    cur.connection.rollback()
                except Exception:
                    pass
                rows = ["ERR"]
            for i, e in enumerate(rows):
                lines.append(f"B{i} {op} {e}")
            if rows == ["ERR"]:
                lines.append(f"B{i} {op} ALLERR")
        with open(out, "w") as f:
            f.write("\n".join(lines) + "\n")
        print(f"WROTE {len(lines)} -> {out}")
    finally:
        try:
            conn.close()
        except Exception:
            pass
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except Exception:
                proc.kill()


if __name__ == "__main__":
    main()
