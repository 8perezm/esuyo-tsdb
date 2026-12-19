#!/usr/bin/env python3
"""Round-4 ON CONFLICT differential vs real PostgreSQL 18.7.

For each generated statement: reset both engines to the same seed,
run the statement on both, compare (a) success/error+sqlstate,
(b) RETURNING rows / rowcount, (c) final table contents.
Classification: MATCH / WRONG (different result or success-vs-error,
unless Esuyo error is a loud 0A000) / LOUD (Esuyo 0A000) /
ERRDIFF (both error, different sqlstate, same final state).
"""
import subprocess, sys, os, time, socket, random, threading

import psycopg

ESUYO_BIN = os.environ["ESUYO_BIN"]
WORK = sys.argv[1]
EPORT = 19963
PPORT = 19964
PGBIN = os.path.expanduser("~/bench/tools/pgserver/usr/lib/postgresql/18/bin")
NCASES_PER_SCHEMA = int(os.environ.get("NCASES", "260"))


def pg_type(sql):
    return sql.replace("LONG", "bigint").replace("TEXT", "text")


def ss(e):
    return getattr(e, "sqlstate", None) or getattr(getattr(e, "diag", None), "sqlstate", None) or "?????"


class C:
    def __init__(self, port, db="postgres"):
        self.c = psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname={db}" if port == EPORT
                                 else f"host=127.0.0.1 port={port} user=postgres dbname={db}",
                                 autocommit=True, connect_timeout=15)
        self.cur = self.c.cursor()
        self.is_esuyo = port == EPORT

    def ex(self, q):
        try:
            self.cur.execute(q)
            if self.cur.description:
                return ("ok", None, self.cur.fetchall(), None)
            return ("ok", None, None, self.cur.rowcount)
        except Exception as e:
            return ("err", ss(e), str(e)[:200], None)

    def close(self):
        try: self.c.close()
        except Exception: pass


SCHEMAS = {
    "pkonly": (["CREATE TABLE t (id LONG PRIMARY KEY, a LONG, b TEXT, v LONG)"], True),
    "pksec": (["CREATE TABLE t (id LONG PRIMARY KEY, a LONG, b TEXT, v LONG)",
               "CREATE UNIQUE INDEX uq_t_a ON t (a)"], True),
    "twosec": (["CREATE TABLE t (id LONG PRIMARY KEY, a LONG, b TEXT, v LONG)",
                "CREATE UNIQUE INDEX uq_t_a ON t (a)",
                "CREATE UNIQUE INDEX uq_t_b ON t (b)"], True),
    "seconly": (["CREATE TABLE t (id LONG, a LONG, b TEXT, v LONG)",
                 "CREATE UNIQUE INDEX uq_t_a ON t (a)",
                 "CREATE UNIQUE INDEX uq_t_b ON t (b)"], True),
    "partial": (["CREATE TABLE t (id LONG PRIMARY KEY, a LONG, b TEXT, v LONG)",
                 "CREATE UNIQUE INDEX uq_t_a ON t (a) WHERE v > 0"], True),
    "expr": (["CREATE TABLE t (id LONG PRIMARY KEY, a LONG, b TEXT, v LONG)",
              "CREATE UNIQUE INDEX uq_t_absa ON t (abs(a))"], True),
    "composite": (["CREATE TABLE t (id LONG PRIMARY KEY, a LONG, b TEXT, v LONG)",
                   "CREATE UNIQUE INDEX uq_t_ab ON t (a, b)"], True),
    "nulls": (["CREATE TABLE t (id LONG PRIMARY KEY, a LONG, b TEXT, v LONG)",
               "CREATE UNIQUE INDEX uq_t_a ON t (a)"], True),
}

SEED = [(1, 10, 'x', 100), (2, 20, 'y', 200), (3, None, 'z', 300),
        (4, 40, None, 400), (5, 50, 'w', -5), (6, 60, 'x2', 0)]


def seed_sql():
    vals = ",".join(
        f"({i},{'NULL' if a is None else a},{'NULL' if b is None else chr(39)+b+chr(39)},{v})"
        for (i, a, b, v) in SEED)
    return f"INSERT INTO t VALUES {vals}"


def norm_rows(rows):
    if rows is None:
        return None
    out = []
    for r in rows:
        out.append(tuple(None if x is None else (int(x) if isinstance(x, int) or str(type(x)) == "<class 'int'>" else x) for x in r))
    return sorted(out, key=lambda t: tuple("" if x is None else str(x) for x in t))


def gen_case(rng, schema):
    a_pool = [10, 20, 40, 50, 60, None, 70, 80, -10, 10]
    b_pool = ['x', 'y', 'w', 'x2', None, 'new1', 'new2']
    id_pool = [1, 2, 3, 7, 8, 9, 1]
    nrows = rng.choice([1, 1, 1, 2, 2, 3])
    rows = []
    for _ in range(nrows):
        rows.append((rng.choice(id_pool), rng.choice(a_pool), rng.choice(b_pool), rng.choice([111, 222, 0, -1, 999])))
    if rng.random() < 0.12 and nrows >= 2:
        rows[1] = (rows[1][0], rows[0][1], rows[1][2], rows[1][3])  # dup a inside statement
    if rng.random() < 0.08 and nrows >= 2:
        rows[1] = rows[0]
    vals = ",".join(f"({i},{'NULL' if a is None else a},{'NULL' if b is None else chr(39)+b+chr(39)},{v})"
                    for (i, a, b, v) in rows)
    target_kind = rng.choices(["none", "id", "a", "b", "ab", "absa", "constraint_pk", "constraint_a", "badcol"],
                               weights=[3, 3, 3, 2, 1, 1, 1, 1, 0.4])[0]
    tgt = {"none": "", "id": " (id)", "a": " (a)", "b": " (b)", "ab": " (a, b)", "absa": " (abs(a))",
           "constraint_pk": " ON CONSTRAINT t_pkey", "constraint_a": " ON CONSTRAINT uq_t_a",
           "badcol": " (zzz)"}[target_kind]
    if target_kind in ("constraint_pk", "constraint_a"):
        tgt = tgt  # already includes ON CONSTRAINT
        oc = "ON CONFLICT" + tgt
    else:
        oc = "ON CONFLICT" + tgt
    action_kind = rng.choices(["nothing", "upd_v", "upd_va", "upd_a", "upd_b", "upd_vadd"],
                              weights=[4, 3, 1, 1, 1, 1])[0]
    where = rng.choices(["", " WHERE t.v < 1000", " WHERE EXCLUDED.v > 150", " WHERE t.v > 10000",
                         " WHERE EXCLUDED.a IS NOT NULL"], weights=[5, 1, 1, 1, 0.5])[0]
    if action_kind == "nothing":
        action = "DO NOTHING" + (where if rng.random() < 0.3 else "")
        if where and not action.startswith("DO NOTHING WHERE"):
            action = "DO NOTHING" + where
    else:
        setmap = {"upd_v": "v = EXCLUDED.v", "upd_va": "a = EXCLUDED.a, v = EXCLUDED.v",
                  "upd_a": "a = EXCLUDED.a", "upd_b": "b = EXCLUDED.b", "upd_vadd": "v = t.v + EXCLUDED.v"}
        action = f"DO UPDATE SET {setmap[action_kind]}" + where
    returning = " RETURNING id, a, b, v" if rng.random() < 0.35 else ""
    return f"INSERT INTO t VALUES {vals} {oc} {action}{returning}"


def final_state(c):
    st, ss_, rows, _ = c.ex("SELECT id, a, b, v FROM t")
    return norm_rows(rows) if st == "ok" else (st, ss_, rows)


def main():
    os.makedirs(WORK, exist_ok=True)
    for p in (f"{PGBIN}/postgres",):
        assert os.path.exists(p), p
    # esuyo
    elog = open(os.path.join(WORK, "esuyo.log"), "wb")
    esrv = subprocess.Popen([ESUYO_BIN, "--data-dir", os.path.join(WORK, "edata"), "--auth", "trust",
                             "--listen", f"127.0.0.1:{EPORT}"], stdout=elog, stderr=subprocess.STDOUT)
    # pg
    pgdata = os.path.join(WORK, "pgdata")
    sockdir = os.path.join(WORK, "pgsock"); os.makedirs(sockdir, exist_ok=True)
    r = subprocess.run([f"{PGBIN}/initdb", "-D", pgdata, "-A", "trust", "--no-instructions",
                        "-U", "postgres"], capture_output=True, text=True, timeout=300)
    print("initdb rc", r.returncode, r.stdout[-300:] if r.returncode else "", flush=True)
    assert r.returncode == 0, r.stderr[-500:]
    r = subprocess.run([f"{PGBIN}/pg_ctl", "-D", pgdata, "-l", os.path.join(WORK, "pg.log"),
                        "-o", f"-p {PPORT} -h 127.0.0.1 -k {sockdir}", "start"], capture_output=True, text=True, timeout=120)
    print("pg_ctl rc", r.returncode, flush=True)
    assert r.returncode == 0, r.stderr[-500:]

    def wait(port, proc):
        t0 = time.time()
        while time.time() - t0 < 60:
            if proc.poll() is not None:
                raise RuntimeError(f"proc exited {proc.returncode}")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=1):
                    return
            except OSError:
                time.sleep(0.2)
        raise RuntimeError("no listen")

    wait(EPORT, esrv)
    time.sleep(2)
    results = {"MATCH": 0, "WRONG": 0, "LOUD": 0, "ERRDIFF": 0, "SETUP-DIFF": 0}
    examples = {"WRONG": [], "LOUD": [], "ERRDIFF": [], "SETUP-DIFF": []}
    total = 0
    try:
        E = C(EPORT); P = C(PPORT)
        rng = random.Random(20261216)
        for sname, (ddl, _x) in SCHEMAS.items():
            E.ex("DROP TABLE IF EXISTS t"); P.ex("DROP TABLE IF EXISTS t")
            est = [E.ex(d) for d in ddl]
            pst = [P.ex(pg_type(d)) for d in ddl]
            e_setup_ok = all(s[0] == "ok" for s in est)
            p_setup_ok = all(s[0] == "ok" for s in pst)
            print(f"INFO schema={sname} esuyo_setup={est} pg_setup_ok={p_setup_ok}", flush=True)
            if not p_setup_ok:
                continue
            if not e_setup_ok:
                results["SETUP-DIFF"] += 1
                examples["SETUP-DIFF"].append((sname, est))
                print(f"SETUP-DIFF schema={sname} esuyo ddl failed, skipping cases", flush=True)
                continue
            seed_e = E.ex(seed_sql()); seed_p = P.ex(seed_sql())
            if seed_e[0] != "ok" or seed_p[0] != "ok":
                print(f"INFO schema={sname} seed esuyo={seed_e} pg={seed_p}", flush=True)
                results["SETUP-DIFF"] += 1
                examples["SETUP-DIFF"].append((sname, seed_e, seed_p))
                continue
            for ci in range(NCASES_PER_SCHEMA):
                sql = gen_case(rng, sname)
                E.ex("DELETE FROM t"); P.ex("DELETE FROM t")
                E.ex(seed_sql()); P.ex(seed_sql())
                er = E.ex(sql); pr = P.ex(sql)
                ef = final_state(E); pf = final_state(P)
                total += 1
                e_ok, p_ok = er[0] == "ok", pr[0] == "ok"
                same_state = ef == pf
                same_out = (norm_rows(er[2]) == norm_rows(pr[2])) if (e_ok and pr[2] is not None or er[2] is not None) else (er[3] == pr[3] if e_ok and p_ok else True)
                if e_ok and p_ok and same_state and same_out:
                    results["MATCH"] += 1
                elif not e_ok and er[1] == "0A000":
                    cat = "LOUD"
                    results[cat] += 1
                    if len(examples[cat]) < 12: examples[cat].append((sname, sql, er, pr))
                elif not e_ok and not p_ok and same_state:
                    results["ERRDIFF"] += 1
                    if len(examples["ERRDIFF"]) < 12: examples["ERRDIFF"].append((sname, sql, er, pr))
                else:
                    results["WRONG"] += 1
                    if len(examples["WRONG"]) < 20:
                        examples["WRONG"].append((sname, sql, ("E", er), ("P", pr), ("Efin", ef), ("Pfin", pf)))
            print(f"INFO schema={sname} done total={total} {results}", flush=True)

        # concurrent ON CONFLICT smoke (pksec shape, on esuyo only for dup check
        # plus PG comparison of the no-dup invariant)
        for label, conn, port in (("esuyo", E, EPORT), ("pg", P, PPORT)):
            conn.ex("DROP TABLE IF EXISTS t")
            conn.ex("CREATE TABLE t (id LONG PRIMARY KEY, a LONG, v LONG)" if label == "esuyo"
                    else "CREATE TABLE t (id bigint PRIMARY KEY, a bigint, v bigint)")
            conn.ex("CREATE UNIQUE INDEX uq_t_a ON t (a)")
            errs = []
            def conc(idx, conn=conn):
                c2 = C(port)
                try:
                    for k in range(200):
                        c2.ex(f"INSERT INTO t VALUES ({k},{k},{k}) ON CONFLICT (a) DO UPDATE SET v = EXCLUDED.v")
                except Exception as e:
                    errs.append(str(e)[:120])
                c2.close()
            ths = [threading.Thread(target=conc, args=(i,)) for i in range(8)]
            for th in ths: th.start()
            for th in ths: th.join(timeout=120)
            st, ss_, rows, _ = conn.ex("SELECT a, count(*) FROM t GROUP BY a HAVING count(*) > 1")
            cnt = conn.ex("SELECT count(*) FROM t")
            print(f"INFO concurrent {label}: duprows={rows} count={cnt} alive={[t.is_alive() for t in ths]} errs={errs[:3]}", flush=True)
            if rows:
                results["WRONG"] += 1; examples["WRONG"].append((f"concurrent-{label}", "dup rows", rows))
        E.close(); P.close()
    finally:
        subprocess.run([f"{PGBIN}/pg_ctl", "-D", pgdata, "-m", "fast", "stop"], capture_output=True, timeout=60)
        esrv.terminate()
        try: esrv.wait(timeout=10)
        except Exception: esrv.kill()
    print(f"SUMMARY onconflict total={total} {results}", flush=True)
    for cat in ("WRONG", "LOUD", "ERRDIFF", "SETUP-DIFF"):
        for ex in examples[cat]:
            print(f"EXAMPLE {cat}: {ex}", flush=True)
    return 1 if results["WRONG"] else 0


if __name__ == "__main__":
    sys.exit(main())
