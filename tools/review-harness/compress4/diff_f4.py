#!/usr/bin/env python3
"""compress4: F4 differential — in-block read paths vs post-BEGIN committed
symbols (aliasing arena/live ids), esuyo 3-node Raft cluster vs PG 18.7.

Per iteration (fresh symbols):
  seeds committed -> A BEGINs and stages ARENA<i> (first arena id, i.e.
  numeric id == A's frozen base_len) -> B autocommits LATE<i> (its live id
  is that same numeric id) and LATE<i> into the committed table -> A runs
  18 read paths; PG mirrors the identical interleaving in its own
  transaction. Results compared as (SQLSTATE, sorted rows). A COMMITs on
  even iterations, ROLLBACKs on odd; post-state compared out-of-tx.

N counts compared statements (18 queries + 1 post-state per iteration).
--negco tampers one expected row to prove the comparator can fail.
Ports: ES PG 23531-33 / raft 23534-36 (f3_probe PB/RB overridden), oracle
23500. Only PIDs this script starts are killed (via f3_probe Cluster).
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

f.PB, f.RB = 23530, 23536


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


QUERIES = [
    ("where-literal", "SELECT qty FROM t WHERE sym = '{L}'",
     "SELECT qty FROM cp_t WHERE sym = '{L}'"),
    ("where-count", "SELECT count(*) FROM t WHERE sym = '{L}'",
     "SELECT count(*) FROM cp_t WHERE sym = '{L}'"),
    ("distinct", "SELECT DISTINCT sym FROM t ORDER BY 1",
     "SELECT DISTINCT sym FROM cp_t ORDER BY 1"),
    ("group-by", "SELECT sym, count(*) FROM t GROUP BY sym ORDER BY 1",
     "SELECT sym, count(*) FROM cp_t GROUP BY sym ORDER BY 1"),
    ("group-by-sum", "SELECT sym, sum(qty) FROM t GROUP BY sym ORDER BY 1",
     "SELECT sym, sum(qty) FROM cp_t GROUP BY sym ORDER BY 1"),
    ("order-by", "SELECT sym FROM t ORDER BY sym",
     "SELECT sym FROM cp_t ORDER BY sym"),
    ("order-by-pairs", "SELECT sym, qty FROM t ORDER BY sym",
     "SELECT sym, qty FROM cp_t ORDER BY sym"),
    ("join", "SELECT t.qty, committed.qty FROM t JOIN committed ON t.sym = committed.sym ORDER BY 1",
     "SELECT cp_t.qty, cp_committed.qty FROM cp_t JOIN cp_committed ON cp_t.sym = cp_committed.sym ORDER BY 1"),
    ("for-update", "SELECT qty FROM t WHERE sym = '{L}' FOR UPDATE",
     "SELECT qty FROM cp_t WHERE sym = '{L}' FOR UPDATE"),
    ("window-order", "SELECT sym, row_number() OVER (ORDER BY sym) FROM t",
     "SELECT sym, row_number() OVER (ORDER BY sym) FROM cp_t"),
    ("window-partition", "SELECT sym, row_number() OVER (PARTITION BY sym ORDER BY qty) FROM t",
     "SELECT sym, row_number() OVER (PARTITION BY sym ORDER BY qty) FROM cp_t"),
    ("sample-by", "SELECT sym, count(*) FROM t SAMPLE BY 1d ORDER BY 1",
     "SELECT sym, count(*) FROM cp_t GROUP BY 1, date_trunc('day', ts) ORDER BY 1"),
    ("latest-on", "SELECT sym FROM t LATEST ON ts PARTITION BY sym",
     "SELECT DISTINCT ON (sym) sym FROM cp_t ORDER BY sym, ts DESC"),
    ("where-arena-literal", "SELECT qty FROM t WHERE sym = '{A}'",
     "SELECT qty FROM cp_t WHERE sym = '{A}'"),
    ("where-in", "SELECT qty FROM t WHERE sym IN ('{L}', '{SB}') ORDER BY qty",
     "SELECT qty FROM cp_t WHERE sym IN ('{L}', '{SB}') ORDER BY qty"),
    ("min-max-sym", "SELECT min(sym), max(sym) FROM t",
     "SELECT min(sym), max(sym) FROM cp_t"),
    ("count-distinct", "SELECT count(DISTINCT sym) FROM t",
     "SELECT count(DISTINCT sym) FROM cp_t"),
    ("where-arena-count", "SELECT count(*) FROM t WHERE sym = '{A}'",
     "SELECT count(*) FROM cp_t WHERE sym = '{A}'"),
]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--iters", type=int, default=60)
    ap.add_argument("--pg-port", type=int, default=23500)
    ap.add_argument("--negco", action="store_true",
                    help="tamper one expected row; PASS = comparator detects it")
    a = ap.parse_args()
    root = pathlib.Path(a.out).resolve()
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    cl = f.Cluster(root / "cluster", a.binary)
    lid = cl.boot()
    log(f"leader={lid}")
    c = cl.conn(lid)
    c.execute("CREATE TABLE t (sym SYMBOL, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)")
    c.execute("CREATE TABLE committed (sym SYMBOL, qty LONG) CLUSTER BY (sym)")
    c.close()
    pg = psycopg.connect(
        f"host=127.0.0.1 port={a.pg_port} user=agent dbname=postgres connect_timeout=5",
        autocommit=True)
    for t in ("cp_t", "cp_committed"):
        pg.execute(f"DROP TABLE IF EXISTS {t}")
    pg.execute("CREATE TABLE cp_t (sym TEXT, ts TIMESTAMP, qty BIGINT)")
    pg.execute("CREATE TABLE cp_committed (sym TEXT, qty BIGINT)")

    compared = 0
    mismatches = []
    tampered = False
    for i in range(a.iters):
        S1, S2 = f"SDA{i}", f"SDB{i}"
        A_, L_ = f"ARENA{i}", f"LATE{i}"
        for conn in (cl.conn(lid), pg):
            conn.execute("DELETE FROM t" if conn is not pg else "DELETE FROM cp_t")
            conn.execute("DELETE FROM committed" if conn is not pg else "DELETE FROM cp_committed")
        c = cl.conn(lid)
        c.execute(f"INSERT INTO t VALUES ('{S1}', '2026-12-01 10:00:00', 1), ('{S2}', '2026-12-01 10:00:00', 2)")
        c.execute(f"INSERT INTO committed VALUES ('JOINME{i}', 7)")
        c.close()
        pg.execute(f"INSERT INTO cp_t VALUES ('{S1}', '2026-12-01 10:00:00', 1), ('{S2}', '2026-12-01 10:00:00', 2)")
        pg.execute(f"INSERT INTO cp_committed VALUES ('JOINME{i}', 7)")

        A = cl.conn(lid)
        A.execute("BEGIN")
        A.execute(f"INSERT INTO t VALUES ('{A_}', '2026-12-01 10:00:00', 3)")
        B = cl.conn(lid)
        B.execute(f"INSERT INTO t VALUES ('{L_}', '2026-12-01 10:00:00', 4)")
        B.execute(f"INSERT INTO committed VALUES ('{L_}', 44)")
        B.close()

        pg.execute("BEGIN")
        pg.execute(f"INSERT INTO cp_t VALUES ('{A_}', '2026-12-01 10:00:00', 3)")
        pg_b = psycopg.connect(
            f"host=127.0.0.1 port={a.pg_port} user=agent dbname=postgres connect_timeout=5",
            autocommit=True)
        pg_b.execute(f"INSERT INTO cp_t VALUES ('{L_}', '2026-12-01 10:00:00', 4)")
        pg_b.execute(f"INSERT INTO cp_committed VALUES ('{L_}', 44)")
        pg_b.close()

        fmt = {"A": A_, "L": L_, "SB": S2}
        for label, esql, psql in QUERIES:
            re_ = outcome(lambda: A.execute(esql.format(**fmt)))
            rp = outcome(lambda: pg.execute(psql.format(**fmt)))
            if a.negco and not tampered and label == "group-by":
                if rp[0] == "OK" and rp[1]:
                    rp = ("OK", [["BOGUS"] + rp[1][0][1:]] + rp[1][1:])
                    tampered = True
            compared += 1
            if re_ != rp:
                mismatches.append((i, label, re_, rp))
                log(f"MISMATCH iter={i} {label}: ES={re_} PG={rp}")
        A.execute("COMMIT" if i % 2 == 0 else "ROLLBACK")
        pg.execute("COMMIT" if i % 2 == 0 else "ROLLBACK")
        A.close()
        # Post-state, out of transaction, on fresh connections.
        fc = cl.conn(lid)
        re_ = outcome(lambda: fc.execute("SELECT sym, qty FROM t ORDER BY sym, qty"))
        fc.close()
        rp = outcome(lambda: pg.execute("SELECT sym, qty FROM cp_t ORDER BY sym, qty"))
        compared += 1
        if re_ != rp:
            mismatches.append((i, "post-state", re_, rp))
            log(f"MISMATCH iter={i} post-state: ES={re_} PG={rp}")

    cl.stop()
    verify = {n: subprocess.run([a.binary, "admin", "verify-data", str(cl.root / f"node{n}")],
                                  capture_output=True, text=True, timeout=300).returncode
              for n in f.NODES}
    syms = {n: cl.sym(n) for n in f.NODES}
    sym_equal = syms[1] == syms[2] == syms[3]
    log(f"verify={verify} sym_equal={sym_equal} sym_lens={[len(syms[n]) for n in f.NODES]}")
    ok = (len(mismatches) >= 1) if a.negco else (len(mismatches) == 0)
    if all(v == 0 for v in verify.values()) and sym_equal:
        pass
    else:
        ok = False
    log(f"RESULT {'PASS' if ok else 'FAIL'} N={compared} mismatches={len(mismatches)} "
        f"{'negco-detected' if a.negco and mismatches else ''}")
    for m in mismatches[:10]:
        log(f"  {m}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
