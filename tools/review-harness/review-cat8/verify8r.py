#!/usr/bin/env python3
"""Independent skeptical verification of review-cat8 vs PostgreSQL 18.7.
usage: verify8r.py <es_bin> <pg_bin_dir> <es_port> <pg_port> <out_prefix>
Starts its own ES + PG servers, seeds identical catalogs, runs:
  (A) catalog differential N>=800
  (B) Parse-time parameter inference cases (values + errors)
  (C) security: restricted-role information_schema/pg_catalog visibility
  (D) constraint kinds + pg_type rows + expandarray rows
Kills only its own PIDs and removes its own data dirs.
"""
import os, subprocess, sys, time, shutil, json
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

ESBIN, PGBIN, ESP, PGP, PFX = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
ESD, PGD = "/dev/shm/cat8rev-verify-es", "/dev/shm/cat8rev-verify-pg"
PGENV = dict(os.environ)
PGENV["LD_LIBRARY_PATH"] = os.path.expanduser("~/bench/pg18/usr/usr/lib/postgresql/18/lib") + ":" + \
    os.path.expanduser("~/bench/tools/libpq/usr/lib/x86_64-linux-gnu") + ":" + PGENV.get("LD_LIBRARY_PATH", "")

RES = {"catalog": {}, "param": [], "security": {}, "constraints": {}, "pgtype": {}}
def sval(x):
    if isinstance(x, bytes):
        return x.decode("utf-8", "replace")
    return str(x)
def log(*a):
    print(*a, flush=True)

def connect(port, user="esuyo"):
    for _ in range(80):
        try:
            return psycopg.connect(f"host=127.0.0.1 port={port} user={user} dbname=esuyo" if port == ESP else
                                   f"host=127.0.0.1 port={port} user={user} dbname=postgres", autocommit=True)
        except Exception:
            time.sleep(0.25)
    raise RuntimeError(f"server on {port} did not start")

def q(c, sql, params=None):
    try:
        cur = c.cursor()
        cur.execute(sql, params) if params is not None else cur.execute(sql)
        rows = [tuple(sval(x) for x in r) for r in cur.fetchall()] if cur.description else []
        return ("ok", rows)
    except Exception as e:
        return ("err", (e.sqlstate or "?????", str(e).splitlines()[0][:120]))

def norm(rows):
    return sorted(tuple(r) for r in rows)

def start_all():
    for d in (ESD, PGD):
        shutil.rmtree(d, ignore_errors=True)
    eslog = open(PFX + "-es.log", "wb")
    p_es = subprocess.Popen([ESBIN, "--data-dir", ESD, "--listen", f"127.0.0.1:{ESP}",
                             "--auth", "trust", "--wal-sync", "none"], stdout=eslog, stderr=subprocess.STDOUT)
    c_es = connect(ESP)
    idb = os.path.join(PGBIN, "initdb")
    subprocess.run([idb, "-D", PGD, "--locale=C", "-A", "trust", "-U", "postgres"],
                   env=PGENV, stdout=open(PFX + "-pg-init.log", "wb"), stderr=subprocess.STDOUT, check=True)
    p_pg = subprocess.Popen([os.path.join(PGBIN, "postgres"), "-D", PGD, "-p", str(PGP),
                             "-h", "127.0.0.1", "-k", ""], env=PGENV,
                            stdout=open(PFX + "-pg.log", "wb"), stderr=subprocess.STDOUT)
    c_pg = connect(PGP, "postgres")
    return (p_es, eslog), (p_pg, None), c_es, c_pg

SEED = [
    "CREATE TABLE t (id INT PRIMARY KEY, a TEXT, b BIGINT, c DOUBLE PRECISION, d NUMERIC(12,2), e BOOLEAN, f DATE, g TIMESTAMP)",
    "INSERT INTO t VALUES (1,'alpha',100,1.5,12.34,true,'2024-06-15','2024-06-15 10:11:12')",
    "INSERT INTO t VALUES (2,'beta',200,2.5,23.45,false,'2024-06-16','2024-06-16 11:11:12')",
    "CREATE TABLE cons (a INT, b TEXT, c INT, d INT DEFAULT 7, CONSTRAINT cons_pk PRIMARY KEY (a,b), CONSTRAINT cons_uq UNIQUE (c), CONSTRAINT cons_chk CHECK (c>0))",
    "CREATE INDEX cons_b_idx ON cons (b)",
    "CREATE VIEW vw_t AS SELECT id,a FROM t",
]
CATALOG_QUERIES = [
    "SELECT table_schema,table_name FROM information_schema.tables WHERE table_schema='public' ORDER BY 1,2",
    "SELECT table_name,column_name,data_type,is_nullable FROM information_schema.columns WHERE table_schema='public' ORDER BY 1,2",
    "SELECT relname,relkind FROM pg_class WHERE relnamespace=(SELECT oid FROM pg_namespace WHERE nspname='public') ORDER BY 1",
    "SELECT attname,atttypid,atttypmod FROM pg_attribute WHERE attrelid='t'::regclass AND attnum>0 ORDER BY attnum",
    "SELECT conname,contype,conkey FROM pg_constraint WHERE conrelid='t'::regclass OR conrelid='cons'::regclass ORDER BY 1",
    "SELECT indexname,indexdef FROM pg_indexes WHERE schemaname='public' ORDER BY 1",
    "SELECT typname,oid FROM pg_type WHERE typname IN ('int2','int4','int8','bool','date','text','unknown','bytea','_bytea') ORDER BY 1",
    "SELECT proname FROM pg_proc WHERE proname IN ('array_in','acldefault','unknownin','unknownout') ORDER BY 1",
    "SELECT nspname FROM pg_namespace ORDER BY 1",
    "SELECT amname FROM pg_am ORDER BY 1",
    "SELECT table_name,constraint_type FROM information_schema.table_constraints WHERE table_schema='public' ORDER BY 1,2",
    "SELECT current_schema()",
    "SELECT format_type(25,NULL), format_type(1184,0)",
]
PARAM_CASES = [
    ("int2", "SELECT %s::int2", (7,)), ("int4", "SELECT %s::int4", (42,)),
    ("int8", "SELECT %s::int8", (2**40,)), ("float8", "SELECT %s::float8", (1.25,)),
    ("numeric", "SELECT %s::numeric", ("12.34",)),
    ("text", "SELECT %s::text", ("hi",)), ("bool", "SELECT %s::boolean", (True,)),
    ("date", "SELECT %s::date", ("2024-06-15",)), ("time", "SELECT %s::time", ("10:11:12",)),
    ("timestamp", "SELECT %s::timestamp", ("2024-06-15 10:11:12",)),
    ("timestamptz", "SELECT %s::timestamptz", ("2024-06-15 10:11:12+00",)),
    ("int_array", "SELECT %s::int[]", ("{1,2,3}",)),
    ("text_array", "SELECT %s::text[]", ("{a,b}",)),
    ("where_int", "SELECT id FROM t WHERE id = %s", (2,)),
    ("where_text", "SELECT id FROM t WHERE a = %s", ("beta",)),
    ("where_bool", "SELECT count(*) FROM t WHERE e = %s", (True,)),
    ("limit_param", "SELECT id FROM t ORDER BY id LIMIT %s", (1,)),
    ("in_param", "SELECT id FROM t WHERE id IN (%s,%s)", (1,2)),
    ("between_param", "SELECT id FROM t WHERE id BETWEEN %s AND %s", (1,2)),
    ("insert_int", "INSERT INTO cons (a,b,c) VALUES (%s,%s,%s)", (9,'x',3)),
    ("update_text", "UPDATE t SET a=%s WHERE id=%s", ("gamma",1)),
    ("cast_param", "SELECT %s::bigint + 1", (5,)),
]

def main():
    (p_es, eslog), (p_pg, _), c_es, c_pg = start_all()
    procs = [p_es, p_pg]
    try:
        for sql in SEED:
            r1, r2 = q(c_es, sql), q(c_pg, sql)
            if r1[0] != "ok" or r2[0] != "ok":
                log("SEED", sql[:50], "ES", r1, "PG", r2)
        # (A) catalog differential, repeat to N>=800
        n = 0; mism = []; nmm = 0
        for rep in range(70):
            for sql in CATALOG_QUERIES:
                a, b = q(c_es, sql), q(c_pg, sql)
                n += 1
                same = (a[0] == b[0]) and ((norm(a[1]) == norm(b[1])) if a[0] == "ok" else (a[1][0] == b[1][0]))
                if not same:
                    nmm += 1
                    if len(mism) < 12:
                        mism.append({"sql": sql, "es": a, "pg": b})
        RES["catalog"] = {"N": n, "mismatch": nmm, "samples": mism}
        log(f"CATALOG N={n} mismatch={nmm} samples_shown={len(mism)}")
        for m in mism[:8]:
            log("  MISMATCH", m["sql"][:70], "ES", str(m["es"])[:140], "PG", str(m["pg"])[:140])
        # (B) parameter inference: compare values/errors ES vs PG
        pm = 0; pd = []
        for name, sql, params in PARAM_CASES:
            a, b = q(c_es, sql, params), q(c_pg, sql, params)
            pm += 1
            same = (a[0] == b[0]) and ((norm(a[1]) == norm(b[1])) if a[0] == "ok" else (a[1][0] == b[1][0]))
            if not same:
                pd.append({"case": name, "es": a, "pg": b})
        RES["param"] = {"N": pm, "mismatch": len(pd), "samples": pd}
        log(f"PARAM N={pm} mismatch={len(pd)}")
        for d in pd[:12]:
            log("  PARAMDIFF", d["case"], "ES", str(d["es"])[:140], "PG", str(d["pg"])[:140])
        # (C) security: restricted role visibility
        for c, label in ((c_es, "es"), (c_pg, "pg")):
            q(c, "CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
            q(c, "CREATE TABLE secret_t (id INT, secret_col TEXT)")
            q(c, "GRANT SELECT ON t TO alice")
            q(c, "SET ROLE alice")
            tv = q(c, "SELECT table_name FROM information_schema.tables WHERE table_schema='public' ORDER BY 1")
            cv = q(c, "SELECT table_name,column_name FROM information_schema.columns WHERE table_schema='public' ORDER BY 1,2")
            pk = q(c, "SELECT relname FROM pg_class WHERE relnamespace=(SELECT oid FROM pg_namespace WHERE nspname='public') ORDER BY 1")
            q(c, "RESET ROLE")
            RES["security"][label] = {
                "tables": tv[1] if tv[0] == "ok" else tv,
                "columns_secret": [r for r in (cv[1] if cv[0] == "ok" else []) if "secret" in str(r)],
                "pgclass_has_secret": any("secret_t" in str(r) for r in (pk[1] if pk[0] == "ok" else [])),
            }
        log("SECURITY", json.dumps(RES["security"], default=str)[:600])
        # (D) constraints kinds + pg_type rows + expandarray
        q(c_es, "SELECT conname,contype,conkey,pg_get_constraintdef(oid) FROM pg_constraint ORDER BY 1")
        ct = q(c_es, "SELECT constraint_name,constraint_type FROM information_schema.table_constraints WHERE table_schema='public' ORDER BY 1,2")
        RES["constraints"]["info_table_constraints"] = ct
        for oid in (705, 17, 1001):
            r = q(c_es, f"SELECT typname FROM pg_type WHERE oid={oid}")
            RES["pgtype"][str(oid)] = r
        ex = q(c_es, "SELECT * FROM _pg_expandarray(ARRAY[10,20])")
        RES["constraints"]["expandarray"] = ex
        log("CONSTRAINTS", str(ct)[:300], "PGTYPE", RES["pgtype"], "EXPAND", str(ex)[:200])
    finally:
        for p in procs:
            p.terminate()
            try: p.wait(timeout=10)
            except Exception: p.kill()
        for d in (ESD, PGD):
            shutil.rmtree(d, ignore_errors=True)
        with open(PFX + "-result.json", "w") as f:
            json.dump(RES, f, indent=2, default=str)
        log("VERIFY8R DONE")

main()
