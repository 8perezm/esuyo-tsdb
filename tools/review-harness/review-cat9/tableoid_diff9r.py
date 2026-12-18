#!/usr/bin/env python3
"""Reviewer cat9: bare-tableoid differential vs PG 18.7, incl. DDL/staleness.
usage: tableoid_diff9r.py <es_bin> <es_port> <pg_port> <out.json>
Starts its own ES + PG servers, seeds identical shapes, compares normalized
results (OID cells mapped through each system's own pg_class), N >= 300.
Kills only its own PIDs; removes its own data dirs.
"""
import os, subprocess, sys, time, shutil, json
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

ESBIN, ESP, PGP, PFX = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
ESD, PGD = "/dev/shm/cat9rev-td-es", "/dev/shm/cat9rev-td-pg"
PGBIN = os.path.expanduser("~/bench/pg18/usr/usr/lib/postgresql/18/bin")
PGENV = dict(os.environ)
PGENV["LD_LIBRARY_PATH"] = ":".join([
    os.path.expanduser("~/bench/pg18/usr/usr/lib/postgresql/18/lib"),
    os.path.expanduser("~/bench/tools/libpq/usr/lib/x86_64-linux-gnu"),
    os.path.expanduser("~/bench/pg18/usr/usr/lib/x86_64-linux-gnu"),
    PGENV.get("LD_LIBRARY_PATH", "")])

def conn(port, user="esuyo", db="esuyo"):
    for _ in range(120):
        try:
            return psycopg.connect(f"host=127.0.0.1 port={port} user={user} dbname={db}", autocommit=True)
        except Exception:
            time.sleep(0.25)
    raise RuntimeError(f"no server on {port}")

def start():
    for d in (ESD, PGD):
        shutil.rmtree(d, ignore_errors=True)
    lf = open(PFX + "-es.log", "wb")
    p_es = subprocess.Popen([ESBIN, "--data-dir", ESD, "--listen", f"127.0.0.1:{ESP}",
                             "--auth", "trust", "--wal-sync", "none"], stdout=lf, stderr=subprocess.STDOUT)
    c_es = conn(ESP)
    subprocess.run([f"{PGBIN}/initdb", "-D", PGD, "--locale=C", "-A", "trust", "-U", "postgres"],
                   env=PGENV, stdout=open(PFX + "-pg-init.log", "wb"), stderr=subprocess.STDOUT, check=True, timeout=300)
    log = open(PFX + "-pg.log", "wb")
    p_pg = subprocess.Popen([f"{PGBIN}/postgres", "-D", PGD, "-p", str(PGP), "-h", "127.0.0.1", "-k", ""],
                            env=PGENV, stdout=log, stderr=subprocess.STDOUT)
    c_pg = conn(PGP, "postgres", "postgres")
    return (p_es, lf), (p_pg, log), c_es, c_pg

def q(c, sql, params=None, prepare=False):
    try:
        cur = c.cursor()
        if params is None:
            cur.execute(sql, prepare=prepare)
        else:
            cur.execute(sql, params, prepare=prepare)
        rows = [tuple(r) for r in cur.fetchall()] if cur.description else []
        return ("ok", rows)
    except Exception as e:
        return ("err", (e.sqlstate or "?????", str(e).splitlines()[0][:120]))

def oidmap(c):
    r = q(c, "SELECT oid, relname, nspname FROM pg_class c LEFT JOIN pg_namespace n ON n.oid=c.relnamespace")
    m = {}
    if r[0] == "ok":
        for oid, name, nsp in r[1]:
            try:
                m[int(oid)] = f"{nsp}.{name}" if nsp else str(name)
            except (TypeError, ValueError):
                pass
    return m

def norm(rows, m):
    out = []
    for row in rows:
        cells = []
        for v in row:
            if isinstance(v, int) and v in m:
                cells.append("OID(" + m[v] + ")")
            elif isinstance(v, bytes):
                cells.append(v.decode("utf-8", "replace"))
            else:
                cells.append(str(v))
        out.append(tuple(cells))
    return sorted(out)

SHAPES = [
    ("bare_select", "SELECT tableoid FROM t ORDER BY id"),
    ("regclass_text", "SELECT tableoid::regclass::text FROM t ORDER BY id"),
    ("join", "SELECT t.id, t.tableoid FROM t JOIN u USING(id) ORDER BY t.id"),
    ("join_alias", "SELECT u.id, u.tableoid FROM u JOIN t USING(id) ORDER BY u.id"),
    ("subquery", "SELECT id, tableoid FROM (SELECT id, tableoid FROM t) x ORDER BY id"),
    ("cte", "WITH c AS (SELECT id, tableoid FROM t) SELECT * FROM c ORDER BY id"),
    ("union", "SELECT id, tableoid FROM t UNION ALL SELECT id, tableoid FROM u ORDER BY id, tableoid"),
    ("aggregate", "SELECT tableoid, count(*) FROM t GROUP BY tableoid ORDER BY tableoid"),
    ("where_eq_regclass", "SELECT id FROM t WHERE tableoid = 't'::regclass ORDER BY id"),
    ("where_ne_regclass", "SELECT id FROM t WHERE tableoid = 'u'::regclass ORDER BY id"),
    ("where_pgclass_oid", "SELECT id FROM t WHERE tableoid = (SELECT oid FROM pg_class WHERE relname='t' AND relkind='r') ORDER BY id"),
    ("catalog_bare", "SELECT oid, tableoid, relname FROM pg_class WHERE relname='t'"),
    ("catalog_only_bare", "SELECT tableoid, typname FROM pg_type WHERE typname='int4'"),
    ("view_bare", "SELECT tableoid FROM v9"),
    ("limit_bare", "SELECT tableoid FROM t LIMIT 1"),
]

SEED = [
    "CREATE TABLE t (id INT, a TEXT)",
    "INSERT INTO t VALUES (1,'x'),(2,'y')",
    "CREATE TABLE u (id INT, b TEXT)",
    "INSERT INTO u VALUES (1,'p'),(2,'q')",
    "CREATE VIEW v9 AS SELECT id FROM t",
]

def seq_cases(c_es, c_pg, rec):
    """DDL / cross-session / cursor / bind-many sequences; each step a case."""
    cases = []
    def cmp(name, sql, prepare=False):
        a, b = q(c_es, sql, prepare=prepare), q(c_pg, sql, prepare=prepare)
        ma, mb = oidmap(c_es), oidmap(c_pg)
        sa = norm(a[1], ma) if a[0] == "ok" else a
        sb = norm(b[1], mb) if b[0] == "ok" else b
        cases.append((name, sa == sb, sa, sb))
    # same-session DDL, rename, drop
    for c, tag in ((c_es, "es"), (c_pg, "pg")):
        q(c, "CREATE TABLE dd (id INT)")
        q(c, "INSERT INTO dd VALUES (1)")
    cmp("ddl_create", "SELECT tableoid::regclass::text FROM dd")
    for c in (c_es, c_pg):
        q(c, "ALTER TABLE dd RENAME TO dd2")
    cmp("ddl_rename", "SELECT tableoid::regclass::text FROM dd2")
    for c in (c_es, c_pg):
        q(c, "DROP TABLE dd2")
    cmp("ddl_drop", "SELECT relname FROM pg_class WHERE relname='dd2'")
    # transaction with DDL
    for c in (c_es, c_pg):
        q(c, "BEGIN"); q(c, "CREATE TABLE dd3 (id INT)")
    cmp("txn_ddl", "SELECT tableoid::regclass::text FROM dd3")
    for c in (c_es, c_pg):
        q(c, "ROLLBACK")
    cmp("txn_rollback", "SELECT relname FROM pg_class WHERE relname='dd3'")
    # cross-session: prepared before table exists in other session, re-execute after
    for c in (c_es, c_pg):
        q(c, "CREATE TABLE late (id INT)")
        q(c, "INSERT INTO late VALUES (1)")
    sql_late = "SELECT tableoid = 'late'::regclass FROM late"
    cmp("prep_late_before", sql_late, prepare=True)
    # other session recreates the table with a new OID
    b_es, b_pg = conn(ESP), conn(PGP, "postgres", "postgres")
    for c in (b_es, b_pg):
        q(c, "DROP TABLE late"); q(c, "CREATE TABLE late (id INT)"); q(c, "INSERT INTO late VALUES (1)")
    cmp("prep_late_after_stale", sql_late, prepare=True)
    cmp("catalog_prep_after_stale", "SELECT relname FROM pg_class WHERE relname='late' AND tableoid = 'pg_class'::regclass", prepare=True)
    b_es.close(); b_pg.close()
    # DECLARE cursor name reuse + DDL
    for c in (c_es, c_pg):
        q(c, "BEGIN")
        q(c, "DECLARE c9 CURSOR FOR SELECT tableoid::regclass::text FROM t")
    cmp("cursor_first", "FETCH ALL FROM c9")
    for c in (c_es, c_pg):
        q(c, "CLOSE c9")
        q(c, "DECLARE c9 CURSOR FOR SELECT tableoid::regclass::text FROM u")
    cmp("cursor_reused", "FETCH ALL FROM c9")
    for c in (c_es, c_pg):
        q(c, "COMMIT")
    # Parse once / Bind many with DDL in between (named prepared statement)
    sql_bind = "SELECT tableoid::regclass::text FROM t WHERE id = 1"
    cmp("bind_first", sql_bind, prepare=True)
    for c in (c_es, c_pg):
        q(c, "ALTER TABLE t RENAME TO t_renamed")
    cmp("bind_after_rename", "SELECT tableoid::regclass::text FROM t_renamed", prepare=True)
    cmp("bind_old_name", sql_bind, prepare=True)
    return cases

def main():
    (p_es, lf), (p_pg, lg), c_es, c_pg = start()
    procs = [p_es, p_pg]
    res = {"N": 0, "mismatch": 0, "samples": [], "errors": [], "sequences": []}
    try:
        for sql in SEED:
            a, b = q(c_es, sql), q(c_pg, sql)
            if a[0] != "ok" or b[0] != "ok":
                res["errors"].append({"seed": sql, "es": a, "pg": b})
        n = 0
        reps = 25  # 15 shapes * 25 = 375 comparisons
        for rep in range(reps):
            for name, sql in SHAPES:
                a, b = q(c_es, sql), q(c_pg, sql)
                ma, mb = oidmap(c_es), oidmap(c_pg)
                sa = norm(a[1], ma) if a[0] == "ok" else a
                sb = norm(b[1], mb) if b[0] == "ok" else b
                n += 1
                if sa != sb:
                    res["mismatch"] += 1
                    if len(res["samples"]) < 25:
                        res["samples"].append({"name": name, "rep": rep, "sql": sql, "es": sa, "pg": sb})
        res["N"] = n
        print(f"SHAPES N={n} mismatch={res['mismatch']}", flush=True)
        seq = seq_cases(c_es, c_pg, res)
        res["sequences"] = [{"name": nm, "same": ok, "es": a, "pg": b} for nm, ok, a, b in seq]
        for s in res["sequences"]:
            print(f"SEQ {s['name']} same={s['same']} ES={str(s['es'])[:100]} PG={str(s['pg'])[:100]}", flush=True)
        for m in res["samples"][:10]:
            print(f"SHAPE_DIFF {m['name']}/{m['rep']} ES={str(m['es'])[:110]} PG={str(m['pg'])[:110]}", flush=True)
    finally:
        for p in procs:
            p.terminate()
            try: p.wait(timeout=10)
            except Exception: p.kill()
        for d in (ESD, PGD):
            shutil.rmtree(d, ignore_errors=True)
        with open(PFX + ".json", "w") as f:
            json.dump(res, f, indent=2, default=str)
        print(f"TABLEOID_DIFF DONE N={res['N']} mismatch={res['mismatch']}", flush=True)

main()
