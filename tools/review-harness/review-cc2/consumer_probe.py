#!/usr/bin/env python3
"""review-cc2 item 3: staged-block id consumers after post-BEGIN live interning.

Deterministic shape: session A opens a block and stages a brand-new symbol
(arena id); session B autocommits a DIFFERENT new symbol (live id = base_len);
session A then runs read paths whose literals/pruning/aggregation use the
block's merged snapshot.  A wrong result (missing row) = HIGH; an error = MEDIUM.
Ports PG 23830-32 / raft 23833-35 (f3_probe globals are overridden).
"""
import argparse, json, pathlib, shutil, subprocess, sys, time
import psycopg
import f3_probe as f

f.PB, f.RB = 23830, 23833


def log(*a): print(*a, flush=True)


def outcome(fn):
    def norm(x):
        return x.decode("utf-8", "replace") if isinstance(x, bytes) else str(x)
    try:
        cur = fn()
        rows = cur.fetchall() if cur is not None else None
        return ("OK", [[norm(x) for x in r] for r in (rows or [])][:20])
    except psycopg.Error as e:
        return (str(e.sqlstate or "?????"), str(e).splitlines()[0][:150])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--out", required=True)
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
    c.execute("INSERT INTO t VALUES ('SEEDA', '2026-12-01 10:00:00', 1)")
    c.execute("INSERT INTO t VALUES ('SEEDB', '2026-12-01 10:00:00', 2)")
    c.execute("INSERT INTO committed VALUES ('JOINME', 7)")
    c.close()
    # PG oracle for expected results (same logical setup)
    pg = psycopg.connect("host=127.0.0.1 port=23800 user=agent dbname=postgres connect_timeout=5",
                         autocommit=True)
    for conn, ddl in ((pg, "CREATE TABLE cp_t (sym TEXT, ts TIMESTAMP, qty BIGINT)"),
                      (pg, "CREATE TABLE cp_committed (sym TEXT, qty BIGINT)")):
        conn.execute("DROP TABLE IF EXISTS " + ddl.split()[2])
        conn.execute(ddl)
    pg.execute("INSERT INTO cp_t VALUES ('SEEDA', '2026-12-01 10:00:00', 1)")
    pg.execute("INSERT INTO cp_t VALUES ('SEEDB', '2026-12-01 10:00:00', 2)")
    pg.execute("INSERT INTO cp_committed VALUES ('JOINME', 7)")

    A = cl.conn(lid)
    A.execute("BEGIN")
    A.execute("INSERT INTO t VALUES ('ARENA_SYM', '2026-12-01 10:00:00', 3)")
    B = cl.conn(lid)
    B.execute("INSERT INTO t VALUES ('LATE_SYM', '2026-12-01 10:00:00', 4)")
    B.close()

    pg.execute("BEGIN")
    pg.execute("INSERT INTO cp_t VALUES ('ARENA_SYM', '2026-12-01 10:00:00', 3)")
    pg_b = psycopg.connect("host=127.0.0.1 port=23800 user=agent dbname=postgres connect_timeout=5",
                           autocommit=True)
    pg_b.execute("INSERT INTO cp_t VALUES ('LATE_SYM', '2026-12-01 10:00:00', 4)")
    pg_b.close()

    # Queries: (label, SQL on ES, SQL on PG)
    queries = [
        ("where-literal", "SELECT qty FROM t WHERE sym = 'LATE_SYM'",
         "SELECT qty FROM cp_t WHERE sym = 'LATE_SYM'"),
        ("where-count", "SELECT count(*) FROM t WHERE sym = 'LATE_SYM'",
         "SELECT count(*) FROM cp_t WHERE sym = 'LATE_SYM'"),
        ("distinct", "SELECT DISTINCT sym FROM t ORDER BY 1",
         "SELECT DISTINCT sym FROM cp_t ORDER BY 1"),
        ("group-by", "SELECT sym, count(*) FROM t GROUP BY sym ORDER BY 1",
         "SELECT sym, count(*) FROM cp_t GROUP BY sym ORDER BY 1"),
        ("order-by", "SELECT sym FROM t ORDER BY sym",
         "SELECT sym FROM cp_t ORDER BY sym"),
        ("join", "SELECT t.qty, committed.qty FROM t JOIN committed ON t.sym=committed.sym ORDER BY 1",
         "SELECT cp_t.qty, cp_committed.qty FROM cp_t JOIN cp_committed ON cp_t.sym=cp_committed.sym ORDER BY 1"),
        ("for-update", "SELECT qty FROM t WHERE sym = 'LATE_SYM' FOR UPDATE",
         "SELECT qty FROM cp_t WHERE sym = 'LATE_SYM' FOR UPDATE"),
        ("window", "SELECT sym, row_number() OVER (ORDER BY sym) FROM t",
         "SELECT sym, row_number() OVER (ORDER BY sym) FROM cp_t"),
        ("sample-by", "SELECT sym, count(*) FROM t SAMPLE BY 1d ORDER BY 1",
         "SELECT sym, count(*) FROM cp_t GROUP BY 1, date_trunc('day', ts) ORDER BY 1"),
        ("latest-on", "SELECT sym FROM t LATEST ON ts PARTITION BY sym",
         "SELECT DISTINCT ON (sym) sym FROM cp_t ORDER BY sym, ts DESC"),
        ("where-arena-literal", "SELECT qty FROM t WHERE sym = 'ARENA_SYM'",
         "SELECT qty FROM cp_t WHERE sym = 'ARENA_SYM'"),
    ]
    results = []
    for label, esql, psql in queries:
        re_ = outcome(lambda: A.execute(esql))
        rp = outcome(lambda: pg.execute(psql))
        same = re_[0] == rp[0] and re_[1] == rp[1]
        results.append((label, re_, rp, same))
        log(f"QUERY {label}: ES={re_[0]} {re_[1][:6]} PG={rp[0]} {rp[1][:6]} same={same}")
    # After ROLLBACK the block view is gone: the committed LATE_SYM row must
    # render with its own text on the leader and on both followers.
    outcome(lambda: A.execute("ROLLBACK"))
    outcome(lambda: pg.execute("ROLLBACK"))
    post = {}
    for n in f.NODES:
        post[n] = outcome(lambda: cl.conn(n).execute(
            "SELECT sym, qty FROM t WHERE sym = 'LATE_SYM'"))
    log(f"POST-ROLLBACK LATE_SYM: {post}")
    cl.stop()
    verify = {n: subprocess.run([a.binary, "admin", "verify-data", str(cl.root / f"node{n}")],
                                capture_output=True, text=True, timeout=300).returncode
              for n in f.NODES}
    sumry = {"queries": len(results), "mismatches": [r[0] for r in results if not r[3]],
             "details": results, "verify": verify, "post_rollback": post}
    (root / "result.json").write_text(json.dumps(sumry, indent=1, default=str))
    log(f"SUMMARY N={len(results)} mismatches={len(sumry['mismatches'])} {sumry['mismatches']} verify={verify}")
    pg.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
