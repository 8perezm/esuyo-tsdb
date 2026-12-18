import os, subprocess, sys, time, shutil
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

BIN = os.path.expanduser("~/bench/pg18/usr/usr/lib/postgresql/18/bin")
ENV = dict(os.environ)
ENV["LD_LIBRARY_PATH"] = ":".join([
    os.path.expanduser("~/bench/tools/libpq/usr/lib/x86_64-linux-gnu"),
    os.path.expanduser("~/bench/pg18/usr/usr/lib/postgresql/18/lib"),
    os.path.expanduser("~/bench/pg18/usr/usr/lib/x86_64-linux-gnu"),
    ENV.get("LD_LIBRARY_PATH", ""),
])
DATA = "/dev/shm/pg18cat9"
PORT = 25432
shutil.rmtree(DATA, ignore_errors=True)
r = subprocess.run([f"{BIN}/initdb", "-D", DATA, "-A", "trust", "-U", "postgres"],
                   capture_output=True, text=True, timeout=300, env=ENV)
assert r.returncode == 0, r.stderr[-500:]
log = open("/dev/shm/pg18cat9.log", "wb")
p = subprocess.Popen([f"{BIN}/postgres", "-D", DATA, "-p", str(PORT), "-k", "/dev/shm",
                      "-c", "listen_addresses=127.0.0.1"], stdout=log, stderr=subprocess.STDOUT, env=ENV)
try:
    conn = None
    for _ in range(60):
        try:
            conn = psycopg.connect(f"host=127.0.0.1 port={PORT} user=postgres dbname=postgres", autocommit=True)
            break
        except Exception:
            time.sleep(0.5)
    assert conn, "oracle did not start"
    cur = conn.cursor()
    cur.execute("SELECT version()")
    print("VERSION:", cur.fetchone()[0])
    cur.execute("CREATE TABLE t (a numeric(12,2), b varchar(10), c numeric, d char(3), e timestamp(3), f numeric(10,-2))")
    cur.execute("""SELECT column_name, data_type, character_maximum_length,
                          numeric_precision, numeric_scale, udt_name
                   FROM information_schema.columns WHERE table_name='t' ORDER BY ordinal_position""")
    for row in cur.fetchall():
        print("F2a ROW:", row)
    for t in ("r", "S", "f", "d", "n", "T", "L", "s", "C"):
        cur.execute("SELECT acldefault(%s, 10::oid)", (t,))
        print(f"F3 acldefault('{t}') =", cur.fetchone()[0])
    conn.close()
    print("ORACLE DONE")
finally:
    p.terminate()
    try:
        p.wait(timeout=15)
    except Exception:
        p.kill()
    shutil.rmtree(DATA, ignore_errors=True)
