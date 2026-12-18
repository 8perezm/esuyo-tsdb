import os, subprocess, sys, time, shutil
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

# usage: cat9_f2f4.py <label=binpath>...   (label 'pgoracle' = PG18.7)
PORT = 23371
specs = []
for a in sys.argv[1:]:
    lab, path = a.split("=", 1)
    specs.append((lab, path))

PGBIN = os.path.expanduser("~/bench/pg18/usr/usr/lib/postgresql/18/bin")
PGENV = dict(os.environ)
PGENV["LD_LIBRARY_PATH"] = ":".join([
    os.path.expanduser("~/bench/tools/libpq/usr/lib/x86_64-linux-gnu"),
    os.path.expanduser("~/bench/pg18/usr/usr/lib/postgresql/18/lib"),
    PGENV.get("LD_LIBRARY_PATH", ""),
])

def trial(conn, user):
    out = {}
    c = conn.cursor()
    def ex(sql):
        try:
            c.execute(sql)
            c.fetchall() if c.description else None
            return ("ok", None)
        except Exception as e:
            return ("err", (getattr(e, "sqlstate", None) or getattr(e, "pgcode", None), str(e).strip().splitlines()[0][:90]))
    out["F2_table_level_pk_unique_check"] = ex(
        "CREATE TABLE cons (a INT, b TEXT, c INT, d INT, PRIMARY KEY (a,b), UNIQUE (c), CHECK (c > 0))")
    out["F2_control_column_level_pk"] = ex(
        "CREATE TABLE cons2 (a INT PRIMARY KEY, b TEXT)")
    out["F4_create_in_public"] = ex(f"CREATE TABLE nope_{user} (id INT)")
    return out

def run_esu(binpath, label):
    data = f"/dev/shm/cat9-f2f4-{label}"
    shutil.rmtree(data, ignore_errors=True)
    log = open(os.path.expanduser(f"~/bench/catalog9/f2f4-{label}.log"), "wb")
    p = subprocess.Popen([binpath, "--data-dir", data, "--listen", f"127.0.0.1:{PORT}",
                          "--auth", "trust", "--wal-sync", "none"], stdout=log, stderr=subprocess.STDOUT)
    try:
        conn = None
        for _ in range(80):
            try:
                conn = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo", autocommit=True)
                break
            except Exception:
                time.sleep(0.5)
        assert conn, label
        c = conn.cursor()
        c.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
        res_admin = trial(conn, "esuyo")
        conn.close()
        conn2 = psycopg.connect(f"host=127.0.0.1 port={PORT} user=alice dbname=esuyo", autocommit=True)
        res_alice = trial(conn2, "alice")
        conn2.close()
        print(f"F2F4 label={label} admin={res_admin}")
        print(f"F2F4 label={label} alice={res_alice}")
    finally:
        p.terminate()
        try: p.wait(timeout=15)
        except Exception: p.kill()
        shutil.rmtree(data, ignore_errors=True)

def run_pg():
    data = "/dev/shm/cat9-f2f4-pgoracle"
    shutil.rmtree(data, ignore_errors=True)
    r = subprocess.run([f"{PGBIN}/initdb", "-D", data, "-A", "trust", "-U", "postgres"],
                       capture_output=True, text=True, timeout=300, env=PGENV)
    assert r.returncode == 0, r.stderr[-300:]
    log = open("/dev/shm/cat9-f2f4-pg.log", "wb")
    p = subprocess.Popen([f"{PGBIN}/postgres", "-D", data, "-p", str(PORT), "-k", "/dev/shm",
                          "-c", "listen_addresses=127.0.0.1"], stdout=log, stderr=subprocess.STDOUT, env=PGENV)
    try:
        conn = None
        for _ in range(80):
            try:
                conn = psycopg.connect(f"host=127.0.0.1 port={PORT} user=postgres dbname=postgres", autocommit=True)
                break
            except Exception:
                time.sleep(0.5)
        assert conn
        c = conn.cursor()
        c.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
        res_admin = trial(conn, "postgres")
        conn.close()
        conn2 = psycopg.connect(f"host=127.0.0.1 port={PORT} user=alice dbname=postgres", autocommit=True)
        res_alice = trial(conn2, "alice")
        conn2.close()
        print(f"F2F4 label=pgoracle admin={res_admin}")
        print(f"F2F4 label=pgoracle alice={res_alice}")
    finally:
        p.terminate()
        try: p.wait(timeout=15)
        except Exception: p.kill()
        shutil.rmtree(data, ignore_errors=True)

for lab, path in specs:
    if lab == "pgoracle":
        run_pg()
    else:
        run_esu(path, lab)
print("F2F4 DONE")
