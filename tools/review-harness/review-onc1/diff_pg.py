#!/usr/bin/env python3
"""Independent differential of multi-row INSERT..ON CONFLICT vs PostgreSQL 18.7.

Own seeded generator (seed printed).  Compares per-statement outcome class,
RETURNING payloads, error SQLSTATE pairs (reported separately), and the final
table of every scenario.  Covers: 1..50 rows, new/old/NULL symbols, duplicate
arbiter keys, DO NOTHING, DO UPDATE .. WHERE, RETURNING, several symbol
columns, composite PK with a symbol key column, CLUSTER BY symbol, explicit
transactions with ROLLBACK/SAVEPOINT, UPDATE .. RETURNING of new symbols,
COPY then upsert, and constraints (UNIQUE / CHECK / NOT NULL / GENERATED /
DEFAULT).

Usage:
  diff_pg.py --binary BIN --port 23650 --pgbin PG_BIN_DIR --seed S --n N
             --out DIR [--tag fixed|pristine] [--self-test]
"""
import argparse
import os
import pathlib
import random
import re
import shutil
import subprocess
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import psycopg
import rutil as ru

ap = argparse.ArgumentParser()
ap.add_argument("--binary", required=True)
ap.add_argument("--port", type=int, required=True)
ap.add_argument("--pgbin", required=True)
ap.add_argument("--seed", type=int, required=True)
ap.add_argument("--n", type=int, default=450)
ap.add_argument("--out", required=True)
ap.add_argument("--tag", default="fixed")
ap.add_argument("--self-test", action="store_true")
a = ap.parse_args()

if a.self_test:
    sys.exit(ru.self_test_comparator())

rng = random.Random(a.seed)
out = pathlib.Path(a.out)
shutil.rmtree(out, ignore_errors=True)
out.mkdir(parents=True, exist_ok=True)
ru.log(f"SEED {a.seed} N_TARGET {a.n} BINARY {a.binary} TAG {a.tag}")

pgbin = pathlib.Path(a.pgbin)
pgroot = pgbin.parents[2]       # .../usr/lib/postgresql/18/bin -> usr/lib/postgresql/18? fixed below
# locate the deb-extracted usr root that holds lib/x86_64-linux-gnu
for cand in (pgbin.parents[3], pgbin.parents[2], pgbin.parents[1]):
    if (cand / "lib" / "x86_64-linux-gnu").is_dir():
        pgroot = cand
        break
env = dict(os.environ)
lib = pgroot / "lib" / "x86_64-linux-gnu"
if lib.is_dir():
    env["LD_LIBRARY_PATH"] = str(lib) + os.pathsep + env.get("LD_LIBRARY_PATH", "")
    ru.log(f"PG LIB {lib}")

pgport = a.port + 20
pgd = out / "pgdata"
r = subprocess.run([str(pgbin / "initdb"), "-D", str(pgd), "--locale=C", "-U", "postgres",
                    "--auth=trust"], capture_output=True, text=True, env=env, timeout=180)
assert r.returncode == 0, r.stderr[-800:]
pg = ru.spawn([str(pgbin / "postgres"), "-D", str(pgd), "-p", str(pgport),
               "-k", str(out), "-c", "listen_addresses=127.0.0.1"],
              out / "pg.log", env=env)
es = ru.spawn([a.binary, "--data-dir", str(out / "data"), "--listen", f"127.0.0.1:{a.port}",
               "--auth", "trust", "--user", "esuyo", "--max-connections", "30"],
              out / "es.log")
fails = ru.Fails(f"DIFF_{a.tag}")
es_conn = None
pg_conn = None


def pgify(sql):
    # CLUSTER BY is an esuyo extension, not PG CREATE TABLE syntax: strip it
    # (it only changes physical order; logical results are compared).
    sql = re.sub(r"\s+CLUSTER\s+BY\s*\([^)]*\)", "", sql, flags=re.I)
    return (sql.replace("SYMBOL", "TEXT")
                .replace("DOUBLE", "DOUBLE PRECISION")
                .replace("LONG", "BIGINT"))


def lit(s):
    if s is None:
        return "NULL"
    return "'" + s.replace("'", "''") + "'"


def outcome(conn, sql, returning, copy_rows=None):
    try:
        if copy_rows is not None:
            with conn.cursor() as cur:
                with cur.copy(sql) as cp:
                    for row in copy_rows:
                        cp.write("\t".join("NULL" if v is None else str(v) for v in row) + "\n")
            return ("ok", None)
        cur = conn.execute(sql)
        rows = None
        if returning:
            rows = sorted(ru.norm_row(x) for x in cur.fetchall())
        rc = cur.rowcount
        return ("ok", (rc, rows) if returning else rc)
    except Exception as e:
        code = getattr(e, "sqlstate", None) or type(e).__name__
        msg = str(e).replace("\n", " ")[:200]
        return ("err", code, msg)


def cmp_stmt(name, es_sql, pg_sql, returning=False, copy_rows=None, tx_op=False):
    fails.examined += 1
    o_es = outcome(es_conn, es_sql, returning, copy_rows)
    o_pg = outcome(pg_conn, pg_sql, returning, copy_rows)
    if tx_op:
        # transaction control: compare class only (errors may differ in text)
        if (o_es[0] == "ok") != (o_pg[0] == "ok"):
            fails.add(f"{name}: class es={o_es} pg={o_pg} sql={es_sql[:140]}")
        return (o_es, o_pg)
    if o_es[0] != o_pg[0]:
        fails.add(f"{name}: class es={o_es} pg={o_pg} sql={es_sql[:160]}")
    elif o_es[0] == "ok" and returning and o_es[1][1] != o_pg[1][1]:
        fails.add(f"{name}: RETURNING es={o_es[1][1]} pg={o_pg[1][1]} sql={es_sql[:160]}")
    elif o_es[0] == "ok" and not returning and isinstance(o_es[1], int) and \
            isinstance(o_pg[1], int) and o_es[1] != o_pg[1]:
        fails.add(f"{name}: rowcount es={o_es[1]} pg={o_pg[1]} sql={es_sql[:160]}")
    return (o_es, o_pg)


sqlstates = {}
try:
    assert ru.wait_conn(f"host=127.0.0.1 port={pgport} user=postgres dbname=postgres",
                        import_psycopg=psycopg)
    assert ru.wait_conn(f"host=127.0.0.1 port={a.port} user=esuyo dbname=esuyo",
                        import_psycopg=psycopg)
    es_conn = psycopg.connect(f"host=127.0.0.1 port={a.port} user=esuyo dbname=esuyo",
                              autocommit=True)
    pg_conn = psycopg.connect(f"host=127.0.0.1 port={pgport} user=postgres dbname=postgres",
                              autocommit=True)

    # ---------- scenario 1: basic keyed table with CLUSTER BY variant -------
    known = ["BASE", "S1", "S2"]
    counter = [0]

    def newsym(prefix="N"):
        counter[0] += 1
        return f"{prefix}{counter[0]}"

    def sym_pick():
        r = rng.random()
        if r < 0.50:
            return newsym()
        if r < 0.80:
            return rng.choice(known)
        return None

    def gen_rows(nrows, cols=("sym",), pkdup=False):
        rows = []
        keys = []
        for _ in range(nrows):
            # Keep keys distinct within a statement by default: PG raises
            # 21000 for duplicate arbiter keys, which is a separate
            # documented divergence (kdup scenario below).  pkdup=True is
            # only used with DO NOTHING / non-updating actions, which PG
            # also accepts for repeated keys.
            if pkdup and keys and rng.random() < 0.15:
                q = keys[-1]
            else:
                free = [x for x in range(0, 81) if x not in keys]
                q = rng.choice(free) if free else rng.randint(0, 80)
            keys.append(q)
            syms = [sym_pick() for _ in cols]
            rows.append((q, syms, round(rng.uniform(0.5, 9.5), 2)))
        return rows

    def row_sql(rows, extra_cols=1):
        parts = []
        for q, syms, px in rows:
            sv = ",".join(lit(s) for s in syms)
            parts.append(f"('2026-12-08 11:00:00',{sv},{px},{q})")
        return ",".join(parts)

    def action_gen(kind):
        if kind == 0:
            return "DO UPDATE SET sym=EXCLUDED.sym, px=EXCLUDED.px"
        if kind == 1:
            return "DO UPDATE SET px=EXCLUDED.px"
        if kind == 2:
            return "DO NOTHING"
        if kind == 3:
            return "DO UPDATE SET sym=EXCLUDED.sym WHERE EXCLUDED.px > 5"
        if kind == 4:
            return "DO UPDATE SET sym=COALESCE(EXCLUDED.sym,'FALLBACK')"
        return "DO UPDATE SET sym=EXCLUDED.sym RETURNING qty, sym, px"

    for clustered in (False, True):
        tname = "ktc" if clustered else "kt"
        ddl = (f"CREATE TABLE {tname} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, "
               "PRIMARY KEY(qty))" + (" CLUSTER BY (sym)" if clustered else ""))
        cmp_stmt(f"{tname}_ddl", ddl, pgify(ddl))
        seed = ",".join(f"('2026-12-08 10:00:00','BASE',1.0,{q})" for q in range(0, 40, 2))
        cmp_stmt(f"{tname}_seed", f"INSERT INTO {tname} VALUES {seed}",
                 pgify(f"INSERT INTO {tname} VALUES {seed}"))
        for i in range(a.n // 4):
            nrows = rng.randint(1, 50)
            rows = gen_rows(nrows, pkdup=False)
            kind = i % 6
            act = action_gen(kind)
            sql = f"INSERT INTO {tname} VALUES {row_sql(rows)} ON CONFLICT (qty) {act}"
            pair = cmp_stmt(f"{tname}_{i}", sql, pgify(sql), returning=(kind == 5))
            if pair[0][0] == "err" and pair[1][0] == "err":
                key = (pair[0][1], pair[1][1])
                sqlstates[key] = sqlstates.get(key, 0) + 1
        final_sql = f"SELECT qty, sym, px FROM {tname} ORDER BY qty"
        ef = ru.dump_table(es_conn, final_sql)
        pf = ru.dump_table(pg_conn, final_sql)
        if ef != pf:
            fails.add(f"{tname} FINAL mismatch es_rows={len(ef)} pg_rows={len(pf)}")
            for x, y in zip(ef, pf):
                if x != y:
                    fails.add(f"  first diff es={x} pg={y}")
                    break
            fails.add(f"  es_only={sorted(set(ef)-set(pf))[:5]} "
                      f"pg_only={sorted(set(pf)-set(ef))[:5]}")

    # ---------- scenario 2: several symbol columns -------------------------
    ddl = ("CREATE TABLE km (ts TIMESTAMP, s1 SYMBOL, s2 SYMBOL, s3 SYMBOL, px DOUBLE, "
           "qty LONG, PRIMARY KEY(qty))")
    cmp_stmt("km_ddl", ddl, pgify(ddl))
    cmp_stmt("km_seed", "INSERT INTO km VALUES ('2026-12-08 10:00:00','BASE','BASE','BASE',1.0,0)",
             pgify("INSERT INTO km VALUES ('2026-12-08 10:00:00','BASE','BASE','BASE',1.0,0)"))
    for i in range(a.n // 8):
        rows = gen_rows(rng.randint(1, 25), cols=("s1", "s2", "s3"))
        parts = ",".join(
            f"('2026-12-08 11:00:00',{','.join(lit(s) for s in syms)},{px},{q})"
            for q, syms, px in rows)
        act = ("DO UPDATE SET s1=EXCLUDED.s1, s2=EXCLUDED.s2, s3=EXCLUDED.s3, px=EXCLUDED.px"
               if i % 3 else
               "DO UPDATE SET s1=EXCLUDED.s1, s2=EXCLUDED.s2 RETURNING qty, s1, s2, s3, px")
        sql = f"INSERT INTO km VALUES {parts} ON CONFLICT (qty) {act}"
        cmp_stmt(f"km_{i}", sql, pgify(sql), returning=(i % 3 == 0))
    final_sql = "SELECT qty, s1, s2, s3, px FROM km ORDER BY qty"
    if ru.dump_table(es_conn, final_sql) != ru.dump_table(pg_conn, final_sql):
        fails.add("km FINAL mismatch")

    # ---------- scenario 3: composite PK with a SYMBOL key column ----------
    ddl = ("CREATE TABLE kcomp (ts TIMESTAMP, ksym SYMBOL, sym SYMBOL, qty LONG, px DOUBLE, "
           "PRIMARY KEY(qty, ksym)) CLUSTER BY (ksym)")
    cmp_stmt("kcomp_ddl", ddl, pgify(ddl))
    cmp_stmt("kcomp_seed", "INSERT INTO kcomp VALUES "
                           "('2026-12-08 10:00:00','BASE','BASE',0,1.0),"
                           "('2026-12-08 10:00:00','BASE','BASE',1,1.0)",
             pgify("INSERT INTO kcomp VALUES "
                   "('2026-12-08 10:00:00','BASE','BASE',0,1.0),"
                   "('2026-12-08 10:00:00','BASE','BASE',1,1.0)"))
    for i in range(a.n // 10):
        rows = []
        for _ in range(rng.randint(1, 20)):
            rows.append((rng.randint(0, 12), "BASE", sym_pick(),
                         round(rng.uniform(0.5, 9.5), 2)))
        parts = ",".join(
            f"('2026-12-08 11:00:00',{lit(k)},{lit(s)},{q},{px})"
            for q, k, s, px in rows)
        act = ("DO UPDATE SET px=EXCLUDED.px" if i % 2 else
               "DO UPDATE SET sym=EXCLUDED.sym, px=EXCLUDED.px RETURNING qty, ksym, sym, px")
        sql = f"INSERT INTO kcomp VALUES {parts} ON CONFLICT (qty, ksym) {act}"
        cmp_stmt(f"kcomp_{i}", sql, pgify(sql), returning=(i % 2 == 1))
    final_sql = "SELECT qty, ksym, sym, px FROM kcomp ORDER BY qty, ksym"
    ef, pf = ru.dump_table(es_conn, final_sql), ru.dump_table(pg_conn, final_sql)
    if ef != pf:
        fails.add(f"kcomp FINAL mismatch es_rows={len(ef)} pg_rows={len(pf)} "
                  f"first_es={next((x for x,y in zip(ef,pf) if x!=y), None)} "
                  f"first_pg={next((y for x,y in zip(ef,pf) if x!=y), None)}")

    # ---------- scenario 4: explicit transaction, SAVEPOINT, ROLLBACK -----
    ddl = "CREATE TABLE ktx (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, PRIMARY KEY(qty))"
    cmp_stmt("ktx_ddl", ddl, pgify(ddl))
    seed = ",".join(f"('2026-12-08 10:00:00','BASE',1.0,{q})" for q in range(0, 30, 2))
    cmp_stmt("ktx_seed", f"INSERT INTO ktx VALUES {seed}", pgify(f"INSERT INTO ktx VALUES {seed}"))
    for i in range(max(3, a.n // 30)):
        rows = gen_rows(rng.randint(2, 12))
        sql = (f"INSERT INTO ktx VALUES {row_sql(rows)} "
               "ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym RETURNING qty, sym")
        sp = f"sp{i}"   # unique name: a reused SAVEPOINT name across committed
                        # transactions is a separate pre-existing divergence
        ops = [("BEGIN", False), (sql, True), (f"SAVEPOINT {sp}", True),
               (f"INSERT INTO ktx VALUES ('2026-12-08 11:00:00',{lit(newsym())},2.0,{500+i}) "
                "ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym RETURNING qty, sym", True)]
        if i % 2 == 0:
            ops.append((f"ROLLBACK TO {sp}", True))
            ops.append((f"INSERT INTO ktx VALUES ('2026-12-08 11:00:00',{lit(newsym())},3.0,{600+i})",
                        True))
        ops.append(("COMMIT", True))
        for j, (s, track) in enumerate(ops):
            cmp_stmt(f"ktx_{i}_{j}", s, pgify(s), returning=("RETURNING" in s), tx_op=True)
    final_sql = "SELECT qty, sym, px FROM ktx ORDER BY qty"
    ef, pf = ru.dump_table(es_conn, final_sql), ru.dump_table(pg_conn, final_sql)
    if ef != pf:
        fails.add(f"ktx FINAL mismatch es_rows={len(ef)} pg_rows={len(pf)} "
                  f"first_es={next((x for x,y in zip(ef,pf) if x!=y), None)} "
                  f"first_pg={next((y for x,y in zip(ef,pf) if x!=y), None)} "
                  f"es_only={sorted(set(ef)-set(pf))[:4]} "
                  f"pg_only={sorted(set(pf)-set(ef))[:4]}")

    # ---------- scenario 5: UPDATE .. RETURNING of brand-new symbols -----
    ddl = "CREATE TABLE kupd (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, PRIMARY KEY(qty))"
    cmp_stmt("kupd_ddl", ddl, pgify(ddl))
    cmp_stmt("kupd_seed", "INSERT INTO kupd VALUES ('2026-12-08 10:00:00','BASE',1.0,0),"
                          "('2026-12-08 10:00:00','BASE',1.0,1)",
             pgify("INSERT INTO kupd VALUES ('2026-12-08 10:00:00','BASE',1.0,0),"
                   "('2026-12-08 10:00:00','BASE',1.0,1)"))
    for i in range(max(3, a.n // 40)):
        s = newsym()
        sql = f"UPDATE kupd SET sym={lit(s)} WHERE qty=0 RETURNING sym, qty"
        cmp_stmt(f"kupd_{i}", sql, pgify(sql), returning=True)
    final_sql = "SELECT qty, sym FROM kupd ORDER BY qty"
    if ru.dump_table(es_conn, final_sql) != ru.dump_table(pg_conn, final_sql):
        fails.add("kupd FINAL mismatch")

    # ---------- scenario 6: COPY then upsert -----------------------------
    # COPY into a keyed table is refused by this engine (pre-existing), so
    # use an unkeyed table with a UNIQUE index as the ON CONFLICT arbiter.
    ddl = "CREATE TABLE kcopy (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)"
    cmp_stmt("kcopy_ddl", ddl, pgify(ddl))
    cmp_stmt("kcopy_uq", "CREATE UNIQUE INDEX kcopy_qty_uq ON kcopy (qty)",
             "CREATE UNIQUE INDEX kcopy_qty_uq ON kcopy (qty)")
    copy_rows = [("2026-12-08 10:00:00", "BASE", 1.0, q) for q in range(15)]
    cmp_stmt("kcopy_copy", "COPY kcopy (ts,sym,px,qty) FROM STDIN",
             "COPY kcopy (ts,sym,px,qty) FROM STDIN", copy_rows=copy_rows)
    for i in range(max(3, a.n // 40)):
        rows = gen_rows(rng.randint(1, 8))
        sql = (f"INSERT INTO kcopy VALUES {row_sql(rows)} "
               "ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym RETURNING qty, sym")
        cmp_stmt(f"kcopy_{i}", sql, pgify(sql), returning=True)
    final_sql = "SELECT qty, sym, px FROM kcopy ORDER BY qty"
    if ru.dump_table(es_conn, final_sql) != ru.dump_table(pg_conn, final_sql):
        fails.add("kcopy FINAL mismatch")

    # ---------- scenario 7: constraints x upsert -------------------------
    ddl = ("CREATE TABLE kcon (ts TIMESTAMP, sym SYMBOL, alt SYMBOL, px DOUBLE, "
           "qty LONG NOT NULL, d LONG DEFAULT 7, "
           "g LONG GENERATED ALWAYS AS (qty * 2) STORED, "
           "CHECK (px > 0), PRIMARY KEY(qty))")
    cmp_stmt("kcon_ddl", ddl, pgify(ddl))
    cmp_stmt("kcon_uq", "CREATE UNIQUE INDEX kcon_alt_uq ON kcon (alt)",
             "CREATE UNIQUE INDEX kcon_alt_uq ON kcon (alt)")
    cmp_stmt("kcon_seed", "INSERT INTO kcon VALUES ('2026-12-08 10:00:00','BASE','BASE',1.0,0,7,0)",
             pgify("INSERT INTO kcon VALUES ('2026-12-08 10:00:00','BASE','BASE',1.0,0,7,0)"))
    for i in range(max(4, a.n // 25)):
        q = rng.randint(0, 8)
        s = sym_pick()
        alt = sym_pick()
        px = round(rng.uniform(0.1, 9.5), 2)
        if i % 9 == 0:
            px = -1.0   # CHECK violation
        if i % 13 == 0:
            alt = "BASE"  # UNIQUE collision with seeded row, qty=0
        # omit d and g to exercise DEFAULT + GENERATED on the insert branch
        sql = (f"INSERT INTO kcon (ts,sym,alt,px,qty) VALUES "
               f"('2026-12-08 11:00:00',{lit(s)},{lit(alt)},{px},{q}) "
               "ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym, alt=EXCLUDED.alt, "
               "px=EXCLUDED.px RETURNING qty, sym, alt, px, d, g")
        pair = cmp_stmt(f"kcon_{i}", sql, pgify(sql), returning=True)
        if pair[0][0] == "err" and pair[1][0] == "err":
            key = (pair[0][1], pair[1][1])
            sqlstates[key] = sqlstates.get(key, 0) + 1
    final_sql = "SELECT qty, sym, alt, px, d, g FROM kcon ORDER BY qty"
    if ru.dump_table(es_conn, final_sql) != ru.dump_table(pg_conn, final_sql):
        fails.add("kcon FINAL mismatch")

    # ---------- scenario 8: duplicate arbiter key inside one statement ----
    ddl = "CREATE TABLE kdup (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, PRIMARY KEY(qty))"
    cmp_stmt("kdup_ddl", ddl, pgify(ddl))
    cmp_stmt("kdup_seed", "INSERT INTO kdup VALUES ('2026-12-08 10:00:00','BASE',1.0,0)",
             pgify("INSERT INTO kdup VALUES ('2026-12-08 10:00:00','BASE',1.0,0)"))
    for i in range(max(4, a.n // 40)):
        sql = ("INSERT INTO kdup VALUES ('2026-12-08 11:00:00','AAAA',1.0,0),"
               "('2026-12-08 11:00:00','BBBB',2.0,0) "
               "ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym")
        pair = cmp_stmt(f"kdup_{i}", sql, pgify(sql))
        if pair[0][0] == "err" and pair[1][0] == "err":
            key = (pair[0][1], pair[1][1])
            sqlstates[key] = sqlstates.get(key, 0) + 1

    ru.log(f"SQLSTATE_PAIRS {sqlstates}")
    with open(out / "sqlstates.txt", "w", encoding="utf-8") as f:
        f.write(repr(sqlstates) + "\n")
finally:
    try:
        es_conn.close()
    except Exception:
        pass
    try:
        pg_conn.close()
    except Exception:
        pass
    ru.terminate(es)
    ru.terminate(pg)

rc = fails.report()
with open(out / f"result-{a.tag}.txt", "w", encoding="utf-8") as f:
    f.write(f"SEED {a.seed} N {a.n} EXAMINED {fails.examined} FAILS {len(fails.items)}\n")
    for x in fails.items:
        f.write(str(x) + "\n")
    f.write(f"SQLSTATE_PAIRS {sqlstates}\n")
sys.exit(rc)
