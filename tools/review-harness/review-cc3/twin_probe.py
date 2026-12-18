#!/usr/bin/env python3
"""review-cc3 deterministic repro for compress4's accepted tag edge.

Same symbol TEXT is staged in A's arena AND committed live by B after BEGIN.
compress4's SymSnapshot::resolve is live-first, so a literal comparison sees
only the live twin; the staged twin is present in the block's row set but
invisible to id-comparison paths (WHERE/GROUP BY/JOIN/ASOF). That is a WRONG
ANSWER (missing row / wrong group), not merely a rendering miss.

Mirrors the interleaving on PG 18.7 and compares sorted rows per path.
Ports: PG 23800, ES PG 23802-04, raft 23811-13. N printed in RESULT.
"""
import argparse
import pathlib
import shutil
import subprocess
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "review-cc2"))
import psycopg  # noqa: E402
import f3_probe as f  # noqa: E402

f.PB, f.RB = 23801, 23810


def log(*a):
    print(*a, flush=True)


def norm(x):
    return x.decode("utf-8", "replace") if isinstance(x, bytes) else str(x)


def outcome(fn):
    try:
        cur = fn()
        rows = cur.fetchall() if cur is not None else None
        return ("OK", sorted([[norm(x) for x in r] for r in (rows or [])]))
    except psycopg.Error as e:
        return (str(e.sqlstate or "?????"), str(e).splitlines()[0][:150])


# Each entry: name, ES query, PG query. {T} is the twin text.
PATHS = [
    ("where-eq-count", "SELECT count(*) FROM t WHERE sym = '{T}'",
     "SELECT count(*) FROM cp_t WHERE sym = '{T}'"),
    ("where-eq-rows", "SELECT qty FROM t WHERE sym = '{T}' ORDER BY qty",
     "SELECT qty FROM cp_t WHERE sym = '{T}' ORDER BY qty"),
    ("group-by", "SELECT sym, count(*) FROM t GROUP BY sym ORDER BY 1",
     "SELECT sym, count(*) FROM cp_t GROUP BY sym ORDER BY 1"),
    ("distinct", "SELECT DISTINCT sym FROM t ORDER BY 1",
     "SELECT DISTINCT sym FROM cp_t ORDER BY 1"),
    ("join-on-sym", "SELECT count(*) FROM t JOIN c ON t.sym = c.sym",
     "SELECT count(*) FROM cp_t JOIN cp_c ON cp_t.sym = cp_c.sym"),
    ("in-list", "SELECT count(*) FROM t WHERE sym IN ('{T}')",
     "SELECT count(*) FROM cp_t WHERE sym IN ('{T}')"),
    ("render-all", "SELECT sym, qty FROM t ORDER BY sym, qty",
     "SELECT sym, qty FROM cp_t ORDER BY sym, qty"),
]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--iters", type=int, default=12)
    ap.add_argument("--seed", type=int, default=777)
    ap.add_argument("--pg-port", type=int, default=23800)
    a = ap.parse_args()
    root = pathlib.Path(a.out).resolve()
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    cl = f.Cluster(root / "cluster", a.binary)
    lid = cl.boot()
    log(f"leader={lid} seed={a.seed}")
    c = cl.conn(lid)
    for s in ("CREATE TABLE t (sym SYMBOL, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)",
              "CREATE TABLE c (sym SYMBOL, qty LONG) CLUSTER BY (sym)"):
        c.execute(s)
    c.close()
    pg = psycopg.connect(
        f"host=127.0.0.1 port={a.pg_port} user=agent dbname=postgres connect_timeout=5",
        autocommit=True)
    pg.execute("DROP TABLE IF EXISTS cp_t")
    pg.execute("DROP TABLE IF EXISTS cp_c")
    pg.execute("CREATE TABLE cp_t (sym TEXT, ts TIMESTAMP, qty BIGINT)")
    pg.execute("CREATE TABLE cp_c (sym TEXT, qty BIGINT)")

    compared, mismatches = 0, []
    for i in range(a.iters):
        T = f"TWIN{a.seed}_{i}"
        for conn, pre in ((cl.conn(lid), ""), (pg, "cp_")):
            conn.execute(f"DELETE FROM {pre}t")
            conn.execute(f"DELETE FROM {pre}c")
            conn.execute(f"INSERT INTO {pre}c VALUES ('{T}', 7)")
            if conn is not pg:
                conn.close()
        A = cl.conn(lid)
        A.execute("BEGIN")
        A.execute(f"INSERT INTO t VALUES ('{T}', '2026-12-01 10:00:00', 3)")
        B = cl.conn(lid)
        B.execute(f"INSERT INTO t VALUES ('{T}', '2026-12-01 10:00:00', 4)")
        B.close()
        pg.execute("BEGIN")
        pg.execute(f"INSERT INTO cp_t VALUES ('{T}', '2026-12-01 10:00:00', 3)")
        pg_b = psycopg.connect(
            f"host=127.0.0.1 port={a.pg_port} user=agent dbname=postgres connect_timeout=5",
            autocommit=True)
        pg_b.execute(f"INSERT INTO cp_t VALUES ('{T}', '2026-12-01 10:00:00', 4)")
        pg_b.close()
        fmt = {"T": T}
        for label, esql, psql in PATHS:
            re_ = outcome(lambda: A.execute(esql.format(**fmt)))
            rp = outcome(lambda: pg.execute(psql.format(**fmt)))
            compared += 1
            if re_ != rp:
                mismatches.append((i, label, re_, rp))
                log(f"MISMATCH iter={i} {label}: ES={re_} PG={rp}")
        A.execute("ROLLBACK")
        pg.execute("ROLLBACK")
        A.close()

    cl.stop()
    verify = {n: subprocess.run([a.binary, "admin", "verify-data", str(cl.root / f"node{n}")],
                                capture_output=True, text=True, timeout=300).returncode
              for n in f.NODES}
    log(f"verify={verify}")
    ok = (len(mismatches) == 0) and all(v == 0 for v in verify.values())
    log(f"RESULT {'PASS' if ok else 'FAIL'} N={compared} mismatches={len(mismatches)}")
    for m in mismatches[:14]:
        log(f"  {m}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
