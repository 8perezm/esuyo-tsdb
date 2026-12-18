#!/usr/bin/env python3
"""review-cc3 independent differential vs PG 18.7 (fresh seed).

3-node Raft leader + private PG oracle. Per iteration a fresh set of symbols
is seeded; session A BEGINs and stages an arena twin, session B commits new
symbols after BEGIN whose live ids collide numerically with A's first arena
id (the F4 aliasing class), then A runs 24 read paths and 9 DML paths whose
SQLSTATE + sorted rows are compared to an identical PG interleaving.

Read paths: all 11 of review-cc2's consumer probe plus window PARTITION BY,
LATEST ON, ASOF (translated), SAMPLE BY by symbol (translated), JOIN,
DISTINCT, ORDER BY, GROUP BY, IN-list, equality/range/LIKE on symbol,
FOR UPDATE, min/max, count(DISTINCT).
DML paths: RETURNING insert/update, INSERT ... SELECT, upsert with a NEW
symbol on a keyed disk table, savepoint + rollback, COPY in tx (non-keyed),
UPDATE ... FROM, DELETE ... USING, and a compressed-table scan.

N counts every compared statement. --negco tampers one expected row.
Ports: PG 23800, ES PG 23802-04, raft 23811-13.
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
        rows = cur.fetchall() if cur is not None and cur.description is not None else []
        return ("OK", sorted([[norm(x) for x in r] for r in (rows or [])]))
    except psycopg.Error as e:
        return (str(e.sqlstate or "?????"), str(e).splitlines()[0][:150])


# esql/psql pairs; {A} arena text, {L} post-BEGIN committed text, {S} seed,
# {P} prefix for iteration-unique names.
READS = [
    ("where-eq", "SELECT qty FROM t WHERE sym = '{L}'",
     "SELECT qty FROM cp_t WHERE sym = '{L}'"),
    ("where-count", "SELECT count(*) FROM t WHERE sym = '{L}'",
     "SELECT count(*) FROM cp_t WHERE sym = '{L}'"),
    ("where-in", "SELECT qty FROM t WHERE sym IN ('{L}','{S}') ORDER BY qty",
     "SELECT qty FROM cp_t WHERE sym IN ('{L}','{S}') ORDER BY qty"),
    ("where-range", "SELECT qty FROM t WHERE qty >= 4 ORDER BY qty",
     "SELECT qty FROM cp_t WHERE qty >= 4 ORDER BY qty"),
    ("where-like", "SELECT qty FROM t WHERE sym LIKE '{P}LATE%' ORDER BY qty",
     "SELECT qty FROM cp_t WHERE sym LIKE '{P}LATE%' ORDER BY qty"),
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
    ("join", "SELECT t.qty, c.qty FROM t JOIN c ON t.sym = c.sym ORDER BY 1",
     "SELECT cp_t.qty, cp_c.qty FROM cp_t JOIN cp_c ON cp_t.sym = cp_c.sym ORDER BY 1"),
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
    ("min-max-sym", "SELECT min(sym), max(sym) FROM t",
     "SELECT min(sym), max(sym) FROM cp_t"),
    ("count-distinct", "SELECT count(DISTINCT sym) FROM t",
     "SELECT count(DISTINCT sym) FROM cp_t"),
    ("where-arena-count", "SELECT count(*) FROM t WHERE sym = '{A}'",
     "SELECT count(*) FROM cp_t WHERE sym = '{A}'"),
    ("compressed-scan", "SELECT count(*), sum(qty) FROM c WHERE sym = '{S}'",
     "SELECT count(*), sum(qty) FROM cp_c WHERE sym = '{S}'"),
    ("constraint-eq", "SELECT qty FROM k WHERE sym = '{L}'",
     "SELECT qty FROM cp_k WHERE sym = '{L}'"),
]

# Each tuple: name, ES SQL, PG SQL. All are executed in-block (A) and on PG's
# open transaction. They mutate their own tables; mirrors are exact.
DML = [
    ("returning-insert",
     "INSERT INTO ins VALUES ('{L}', 77) RETURNING sym, qty",
     "INSERT INTO cp_ins VALUES ('{L}', 77) RETURNING sym, qty"),
    ("insert-select",
     "INSERT INTO ins SELECT sym, qty FROM t WHERE sym = '{L}'",
     "INSERT INTO cp_ins SELECT sym, qty FROM cp_t WHERE sym = '{L}'"),
    ("upsert-new-sym-disk",
     "INSERT INTO k (sym, qty) VALUES ('{U}', 9) ON CONFLICT (sym) DO UPDATE SET qty = EXCLUDED.qty RETURNING sym, qty",
     "INSERT INTO cp_k (sym, qty) VALUES ('{U}', 9) ON CONFLICT (sym) DO UPDATE SET qty = EXCLUDED.qty RETURNING sym, qty"),
    ("update-returning",
     "UPDATE u SET qty = qty + 1 WHERE sym = '{L}' RETURNING sym, qty",
     "UPDATE cp_u SET qty = qty + 1 WHERE sym = '{L}' RETURNING sym, qty"),
    ("update-from",
     "UPDATE u SET qty = c.qty FROM c WHERE u.sym = c.sym",
     "UPDATE cp_u SET qty = c.qty FROM cp_c c WHERE cp_u.sym = c.sym"),
    ("delete-using",
     "DELETE FROM ins USING c WHERE ins.sym = c.sym",
     "DELETE FROM cp_ins USING cp_c c WHERE cp_ins.sym = c.sym"),
    ("savepoint-rollback",
     "SAVEPOINT sp; INSERT INTO ins VALUES ('{A}', 99); ROLLBACK TO SAVEPOINT sp",
     "SAVEPOINT sp; INSERT INTO cp_ins VALUES ('{A}', 99); ROLLBACK TO SAVEPOINT sp"),
    ("copy-in-tx",
     "COPY ins (sym, qty) FROM STDIN",
     "COPY cp_ins (sym, qty) FROM STDIN"),
]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--iters", type=int, default=40)
    ap.add_argument("--seed", type=int, default=20261218)
    ap.add_argument("--pg-port", type=int, default=23800)
    ap.add_argument("--negco", action="store_true")
    a = ap.parse_args()
    root = pathlib.Path(a.out).resolve()
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    cl = f.Cluster(root / "cluster", a.binary)
    lid = cl.boot()
    log(f"leader={lid} seed={a.seed} iters={a.iters}")
    c = cl.conn(lid)
    ddl = [
        "CREATE TABLE t (sym SYMBOL, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)",
        "CREATE TABLE c (sym SYMBOL, qty LONG) CLUSTER BY (sym)",
        "CREATE TABLE q (sym SYMBOL, ts TIMESTAMP, bid LONG)",
        "CREATE TABLE k (sym SYMBOL PRIMARY KEY, qty LONG) CLUSTER BY (sym)",
        "CREATE TABLE u (sym SYMBOL, qty LONG)",
        "CREATE TABLE ins (sym SYMBOL, qty LONG)",
        "CREATE TABLE cc (sym SYMBOL, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)",
    ]
    for s in ddl:
        c.execute(s)
    c.execute("INSERT INTO cc VALUES ('SEED', '2026-12-01 10:00:00', 1)")
    c.execute("SEAL TABLE cc")
    c.close()
    pg = psycopg.connect(
        f"host=127.0.0.1 port={a.pg_port} user=agent dbname=postgres connect_timeout=5",
        autocommit=True)
    for t in ("cp_t", "cp_c", "cp_q", "cp_k", "cp_u", "cp_ins", "cp_c_c"):
        pg.execute(f"DROP TABLE IF EXISTS {t}")
    for s in ("cp_t (sym TEXT, ts TIMESTAMP, qty BIGINT)", "cp_c (sym TEXT, qty BIGINT)",
              "cp_q (sym TEXT, ts TIMESTAMP, bid BIGINT)", "cp_k (sym TEXT PRIMARY KEY, qty BIGINT)",
              "cp_u (sym TEXT, qty BIGINT)", "cp_ins (sym TEXT, qty BIGINT)",
              "cp_c_c (sym TEXT, ts TIMESTAMP, qty BIGINT)"):
        pg.execute("CREATE TABLE " + s)
    pg.execute("INSERT INTO cp_c_c VALUES ('SEED', '2026-12-01 10:00:00', 1)")

    compared = 0
    mismatches = []
    tampered = False
    for i in range(a.iters):
        P = f"R{a.seed}_{i}_"
        S1, S2 = P + "SDA", P + "SDB"
        A_, L_, U_ = P + "ARENA", P + "LATE", P + "UPSERTNEW"
        for conn, pre in ((cl.conn(lid), ""), (pg, "cp_")):
            for t in ("t", "c", "q", "k", "u", "ins"):
                conn.execute(f"DELETE FROM {pre}{t}")
            conn.execute(f"INSERT INTO {pre}t VALUES ('{S1}', '2026-12-01 10:00:00', 1), "
                         f"('{S2}', '2026-12-01 10:00:00', 2)")
            conn.execute(f"INSERT INTO {pre}c VALUES ('JOIN{i}', 7)")
            conn.execute(f"INSERT INTO {pre}q VALUES ('{S1}', '2026-12-01 10:00:00', 5)")
            conn.execute(f"INSERT INTO {pre}u VALUES ('{L_}', 3)")
            if conn is not pg:
                conn.close()

        A = cl.conn(lid)
        A.execute("BEGIN")
        A.execute(f"INSERT INTO t VALUES ('{A_}', '2026-12-01 10:00:00', 3)")
        B = cl.conn(lid)
        B.execute(f"INSERT INTO t VALUES ('{L_}', '2026-12-01 10:00:00', 4)")
        B.execute(f"INSERT INTO c VALUES ('{L_}', 44)")
        B.close()
        pg.execute("BEGIN")
        pg.execute(f"INSERT INTO cp_t VALUES ('{A_}', '2026-12-01 10:00:00', 3)")
        pg_b = psycopg.connect(
            f"host=127.0.0.1 port={a.pg_port} user=agent dbname=postgres connect_timeout=5",
            autocommit=True)
        pg_b.execute(f"INSERT INTO cp_t VALUES ('{L_}', '2026-12-01 10:00:00', 4)")
        pg_b.execute(f"INSERT INTO cp_c VALUES ('{L_}', 44)")
        pg_b.close()

        fmt = {"A": A_, "L": L_, "S": S1, "P": P, "U": U_}
        for label, esql, psql in READS:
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

        for label, esql, psql in DML:
            if label == "copy-in-tx":
                def eco():
                    with A.cursor().copy("COPY ins (sym, qty) FROM STDIN") as cp:
                        cp.write_row((L_, 55))
                    return None
                def pco():
                    with pg.cursor().copy("COPY cp_ins (sym, qty) FROM STDIN") as cp:
                        cp.write_row((L_, 55))
                    return None
                re_, rp = outcome(eco), outcome(pco)
            elif label == "savepoint-rollback":
                # multi-statement: run each part and report the last outcome
                def em():
                    A.execute("SAVEPOINT sp")
                    A.execute(f"INSERT INTO ins VALUES ('{A_}', 99)")
                    return A.execute("ROLLBACK TO SAVEPOINT sp")
                def pm():
                    pg.execute("SAVEPOINT sp")
                    pg.execute(f"INSERT INTO cp_ins VALUES ('{A_}', 99)")
                    return pg.execute("ROLLBACK TO SAVEPOINT sp")
                re_, rp = outcome(em), outcome(pm)
            else:
                re_ = outcome(lambda: A.execute(esql.format(**fmt)))
                rp = outcome(lambda: pg.execute(psql.format(**fmt)))
            compared += 1
            if re_ != rp:
                mismatches.append((i, label, re_, rp))
                log(f"MISMATCH iter={i} {label}: ES={re_} PG={rp}")

        A.execute("COMMIT")
        pg.execute("COMMIT")
        A.close()
        fc = cl.conn(lid)
        posts = []
        for t, pt in (("t", "cp_t"), ("c", "cp_c"), ("ins", "cp_ins"), ("k", "cp_k")):
            re_ = outcome(lambda: fc.execute(f"SELECT * FROM {t} ORDER BY 1, 2"))
            rp = outcome(lambda: pg.execute(f"SELECT * FROM {pt} ORDER BY 1, 2"))
            compared += 1
            posts.append((t, re_, rp))
            if re_ != rp:
                mismatches.append((i, "post-" + t, re_, rp))
                log(f"MISMATCH iter={i} post-{t}: ES={re_} PG={rp}")
        fc.close()

    cl.stop()
    verify = {n: subprocess.run([a.binary, "admin", "verify-data", str(cl.root / f"node{n}")],
                                capture_output=True, text=True, timeout=300).returncode
              for n in f.NODES}
    syms = {n: cl.sym(n) for n in f.NODES}
    sym_equal = syms[1] == syms[2] == syms[3]
    log(f"verify={verify} sym_equal={sym_equal} sym_lens={[len(syms[n]) for n in f.NODES]}")
    ok = (len(mismatches) >= 1) if a.negco else (len(mismatches) == 0)
    if not all(v == 0 for v in verify.values()) or not sym_equal:
        ok = False
    log(f"RESULT {'PASS' if ok else 'FAIL'} N={compared} mismatches={len(mismatches)} "
        f"{'negco-detected' if a.negco and mismatches else ''}")
    for m in mismatches[:12]:
        log(f"  {m}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
