#!/usr/bin/env python3
"""Round-5 equivalence proof: generated float-comparison query set.

Every query is `<op> x const` (both orientations) over a dataset of
finite values, +Inf, -Inf, computed NaN (Inf-Inf, Inf*0 in a
subquery UNION), NULL and -0.0, in several query forms (storage
scan, subquery relation, CASE projection, fused count(*), fused
count over subquery, arithmetic fused predicate, filtered sum of
id). The same deterministic query list is run against an esuyo
binary or PostgreSQL; each output line is
`<seq> <variant/form/op/const/side> <ids|count,sum>`.

Stored NaN is deliberately not used: esuyo reads it back as NULL
(accepted parity, docs/design/FLOAT-NULL-VS-NAN.md) while PG keeps
it, so stored NaN would differ by design. Computed NaN agrees.

Usage:
  proof5.py esuyo <bin> <port> <outfile>
  proof5.py pg <dsn> <outfile>
"""
import sys, subprocess, time, random
import psycopg

OPS = ["=", "<>", "<", "<=", ">", ">="]
# (sql_literal, tag) - float literals, int literals and special consts.
CONSTS = [
    ("0.0", "zp"), ("-0.0", "zm"), ("1.0", "one"), ("-1.0", "mone"),
    ("500.0", "f500"), ("500", "i500"), ("-500.5", "mf500"),
    ("0.1", "p1"), ("2.5", "p25"), ("-2.5", "m25"),
    ("'Infinity'::float8", "pinf"), ("'-Infinity'::float8", "minf"),
    ("'NaN'::float8", "nan"), ("1e308", "big"), ("-1e308", "mbig"),
    ("1e-300", "tiny"), ("5e-324", "denorm"), ("NULL", "null"),
]

SPECIALS = [
    (101, "'Infinity'::float8"), (102, "'-Infinity'::float8"),
    (103, "NULL"), (104, "-0.0"), (105, "0.0"),
]


def dataset_rows(variant):
    rnd = random.Random(20261216 + variant)
    rows = [(i + 1, repr(rnd.uniform(-1000, 1000))) for i in range(40)]
    rows += [(41, "1e16"), (42, "-1e16"), (43, "4503599627370496.0")]
    rows += SPECIALS
    return rows


SUBQ = ("(SELECT id, x FROM t UNION ALL "
        "SELECT 9001, 'Infinity'::float8 - 'Infinity'::float8 UNION ALL "
        "SELECT 9002, 'Infinity'::float8 * 0.0) q")


def gen_queries(variant):
    """Yield (sig, sql, kind) - kind 'ids' or 'agg'."""
    for ci, (clit, ctag) in enumerate(CONSTS):
        for oi, op in enumerate(OPS):
            for side in (0, 1):  # 0: x<op>c  1: c<op>x
                cond = f"x {op} {clit}" if side == 0 else f"{clit} {op} x"
                sig = f"v{variant} c{ci} o{oi} s{side}"
                yield (sig + " f0", f"SELECT id FROM t WHERE {cond} ORDER BY id", "ids")
                yield (sig + " f1", f"SELECT id FROM {SUBQ} WHERE {cond} ORDER BY id", "ids")
                yield (sig + " f2", f"SELECT count(*) FROM t WHERE {cond}", "one")
                yield (sig + " f3", f"SELECT count(*) FROM {SUBQ} WHERE {cond}", "one")
                yield (sig + " f4",
                       f"SELECT count(*), coalesce(sum(id),0) FROM {SUBQ} WHERE x + 0.0 {op} {clit}" if side == 0
                       else f"SELECT count(*), coalesce(sum(id),0) FROM {SUBQ} WHERE {clit} {op} x + 0.0",
                       "agg")
                yield (sig + " f5",
                       f"SELECT id FROM (SELECT id, CASE WHEN {cond} THEN x ELSE NULL END AS y FROM {SUBQ}) s WHERE y IS NOT NULL ORDER BY id",
                       "ids")
                yield (sig + " f6", f"SELECT count(*), coalesce(sum(id),0) FROM t WHERE {cond}", "agg")


def run_variant(cur, variant, out, seq):
    cur.execute("DROP TABLE IF EXISTS t")
    cur.execute("CREATE TABLE t(id INT, x float8)")
    vals = ",".join(f"({i},{lit})" for i, lit in dataset_rows(variant))
    cur.execute(f"INSERT INTO t VALUES {vals}")
    for sig, sql, kind in gen_queries(variant):
        try:
            cur.execute(sql)
            if kind == "ids":
                res = ",".join(str(r[0]) for r in cur.fetchall())
            elif kind == "one":
                res = str(cur.fetchone()[0])
            else:
                row = cur.fetchone()
                res = f"{row[0]},{row[1]}"
        except Exception as e:  # recorded so a diff surfaces it
            res = "ERR:" + type(e).__name__
            print("QUERY_ERR", sig, sql, e, flush=True)
        out.write(f"{seq} {sig} {res}\n")
        seq += 1
    return seq


def main():
    mode = sys.argv[1]
    outpath = sys.argv[-1]
    proc = None
    if mode == "esuyo":
        binary, port = sys.argv[2], int(sys.argv[3])
        log = open(f"/dev/shm/proof5-{port}.log", "ab")
        proc = subprocess.Popen(
            [binary, "--data-dir", ":memory:", "--listen", f"127.0.0.1:{port}",
             "--auth", "trust", "--user", "esuyo"],
            stdout=log, stderr=log, stdin=subprocess.DEVNULL)
        dsn = f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo"
    else:
        dsn = sys.argv[2]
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
        seq = 0
        with open(outpath, "w") as out:
            for variant in range(15):
                seq = run_variant(cur, variant, out, seq)
        print(f"WROTE seq={seq} -> {outpath}")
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
