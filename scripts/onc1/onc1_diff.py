#!/usr/bin/env python3
"""Differential upsert test: same generated statements on esuyo (single
node) and PostgreSQL, compare per-statement outcome + final table.
Usage: onc1_diff.py --binary B --port P --pgbin DIR --seed S --n 300 --out DIR
pgbin = dir containing initdb/pg_ctl/postgres (PG16 on laptop).
Exit 0 iff all statements agree (outcome class) and final tables match."""
import argparse, os, pathlib, random, shutil, subprocess, sys, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu
import psycopg

ap = argparse.ArgumentParser()
ap.add_argument("--binary", required=True)
ap.add_argument("--port", type=int, required=True)
ap.add_argument("--pgbin", required=True)
ap.add_argument("--seed", type=int, default=20261218)
ap.add_argument("--n", type=int, default=300)
ap.add_argument("--out", required=True)
a = ap.parse_args()
root = pathlib.Path(a.out)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True, exist_ok=True)
rng = random.Random(a.seed)
pgd = root / "pgdata"
pgport = a.port + 11
env = dict(os.environ)
_pgroot = pathlib.Path(a.pgbin).parents[3]  # .../usr/lib/postgresql/16/bin -> usr
_lib = _pgroot / "lib" / "x86_64-linux-gnu"
if _lib.is_dir():
    env["LD_LIBRARY_PATH"] = str(_lib) + os.pathsep + env.get("LD_LIBRARY_PATH", "")

def sh(cmd, **kw):
    return subprocess.run(cmd, capture_output=True, text=True, timeout=120, env=env, **kw)

procs = []
def wait_conn(dsn, timeout=60):
    end = time.time() + timeout
    while time.time() < end:
        try:
            psycopg.connect(dsn, autocommit=True).close()
            return True
        except Exception:
            time.sleep(0.2)
    return False

fails = []
examined = 0
try:
    r = sh([f"{a.pgbin}/initdb", "-D", str(pgd), "--locale=C", "-U", "postgres", "--auth=trust"])
    assert r.returncode == 0, r.stderr[-500:]
    procs.append(cu.spawn([f"{a.pgbin}/postgres", "-D", str(pgd), "-p", str(pgport),
                           "-k", str(root), "-c", "listen_addresses=127.0.0.1"], root / "pg.log", env=env))
    es = cu.spawn([a.binary, "--data-dir", str(root / "data"), "--listen", f"127.0.0.1:{a.port}",
                   "--auth", "trust", "--user", "esuyo", "--max-connections", "20"], root / "srv.log")
    procs.append(es)
    pg_dsn = f"host=127.0.0.1 port={pgport} user=postgres dbname=postgres"
    es_dsn = f"host=127.0.0.1 port={a.port} user=esuyo dbname=esuyo"
    assert wait_conn(pg_dsn), "pg up"
    assert wait_conn(es_dsn), "esuyo up"

    # Generate statements first (deterministic from seed) so both sides run identical text.
    known_syms = ["BASE", "S1", "S2"]
    stmts = []
    fresh = 0
    for i in range(a.n):
        rows = rng.randint(1, 6)
        kind = rng.random()
        vals = []
        keys = []
        for _ in range(rows):
            if rng.random() < 0.7:
                q = rng.randint(0, 60)
            else:
                fresh += 1
                q = 1000 + fresh if rng.random() < 0.5 else rng.randint(0, 60)
            if rng.random() < 0.12:
                dup = rng.random() < 0.5
                q = keys[-1] if (keys and dup) else q
            keys.append(q)
            r0 = rng.random()
            if r0 < 0.45:
                fresh += 1
                sym = f"NEW{fresh}"
            elif r0 < 0.8:
                sym = rng.choice(known_syms)
            elif r0 < 0.9:
                sym = None
            else:
                fresh += 1
                sym = f"X{fresh}_{i}"
            if sym:
                known_syms.append(sym)
            px = round(rng.uniform(0.5, 9.5), 2)
            vals.append((q, sym, px))
        action = rng.random()
        parts = ",".join(
            "(%s,%s,%s)" % ("NULL" if s is None else "$S$", px) if False else
            f"('2026-12-08 11:00:00',{'NULL' if s is None else chr(39)+s+chr(39)},{px},{q})"
            for (q, s, px) in vals)
        if action < 0.45:
            act = "DO UPDATE SET sym=EXCLUDED.sym, px=EXCLUDED.px"
        elif action < 0.6:
            act = "DO UPDATE SET px=EXCLUDED.px"
        elif action < 0.72:
            act = "DO NOTHING"
        elif action < 0.85:
            act = "DO UPDATE SET sym=EXCLUDED.sym WHERE EXCLUDED.px > 5"
        elif action < 0.93:
            act = "DO UPDATE SET sym=COALESCE(EXCLUDED.sym, 'FALLBACK')"
        else:
            act = "DO UPDATE SET sym=EXCLUDED.sym, px=EXCLUDED.px RETURNING qty, sym, px"
        stmts.append(f"INSERT INTO kt VALUES {parts} ON CONFLICT (qty) {act}")

    create = "CREATE TABLE kt (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, PRIMARY KEY(qty))"
    # PG has no SYMBOL type: TEXT is the oracle equivalent.
    pg_create = (create.replace("SYMBOL", "TEXT")
                      .replace("DOUBLE", "DOUBLE PRECISION")
                      .replace("LONG", "BIGINT"))
    with psycopg.connect(pg_dsn, autocommit=True) as pc, \
         psycopg.connect(es_dsn, autocommit=True) as ec:
        pc.execute(pg_create)
        ec.execute(create)
        seed = ",".join(f"('2026-12-08 10:00:00','BASE',1.0,{q})" for q in range(40))
        pc.execute(f"INSERT INTO kt VALUES {seed}")
        ec.execute(f"INSERT INTO kt VALUES {seed}")
        for idx, sql in enumerate(stmts):
            examined += 1
            outcomes = {}
            for tag, conn in (("pg", pc), ("es", ec)):
                try:
                    cur = conn.execute(sql)
                    if "RETURNING" in sql:
                        rows = sorted(cur.fetchall())
                        def norm(r):
                            s = r[1]
                            if isinstance(s, bytes):
                                s = s.decode()
                            return (int(r[0]), s, float(r[2]))
                        outcomes[tag] = ("ok", [norm(r) for r in rows])
                    else:
                        outcomes[tag] = ("ok", cur.rowcount)
                except Exception as e:
                    outcomes[tag] = ("err", getattr(e, "sqlstate", None) or type(e).__name__)
                    try:
                        conn.rollback()
                    except Exception:
                        pass
            pg_o, es_o = outcomes["pg"], outcomes["es"]
            # Outcome class must agree; for RETURNING compare payloads.
            if pg_o[0] != es_o[0]:
                fails.append(f"stmt {idx}: pg={pg_o} es={es_o} sql={sql[:160]}")
            elif "RETURNING" in sql and pg_o[0] == "ok" and pg_o[1] != es_o[1]:
                fails.append(f"stmt {idx} RETURNING mismatch pg={pg_o[1]} es={es_o[1]}")
            if len(fails) > 20:
                break
        def dump(conn):
            rows = conn.execute("SELECT qty, sym, px FROM kt ORDER BY qty").fetchall()
            def n2(r):
                s = r[1]
                if isinstance(s, bytes):
                    s = s.decode()
                return (int(r[0]), s, round(float(r[2]), 6) if r[2] is not None else None)
            return [n2(r) for r in rows]
        pg_final, es_final = dump(pc), dump(ec)
    if pg_final != es_final:
        fails.append(f"FINAL TABLE MISMATCH pg_rows={len(pg_final)} es_rows={len(es_final)}")
        for x, y in zip(pg_final, es_final):
            if x != y:
                fails.append(f"  first diff pg={x} es={y}")
                break
    print(f"SEED {a.seed} EXAMINED {examined} FAILS {len(fails)}")
    for f in fails[:20]:
        print("FAIL", f)
finally:
    for p in procs:
        cu.terminate(p)
print("RESULT", "PASS" if not fails else "FAIL", f"N={examined}")
sys.exit(0 if not fails else 1)
