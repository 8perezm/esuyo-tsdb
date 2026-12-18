import os, subprocess, sys, time, shutil
sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg

# usage: cat8_negctrl.py <fixed_bin> <broken_bin>
FIXED, BROKEN = sys.argv[1], sys.argv[2]
PORT = 23371

def start(binpath, label):
    data = f"/dev/shm/catalog8-neg-{label}"
    shutil.rmtree(data, ignore_errors=True)
    log = open(os.path.expanduser(f"~/bench/catalog8/neg-{label}.log"), "wb")
    p = subprocess.Popen([binpath, "--data-dir", data, "--listen", f"127.0.0.1:{PORT}",
                          "--auth", "trust", "--wal-sync", "none"], stdout=log, stderr=subprocess.STDOUT)
    conn = None
    for _ in range(120):
        try:
            conn = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo", autocommit=True)
            break
        except Exception:
            time.sleep(0.5)
    assert conn, f"{label} did not start"
    return p, conn, data

def run(binpath, label):
    p, conn, data = start(binpath, label)
    try:
        cur = conn.cursor()
        # --- Probe E: executemany coalescing (N=20000 rows) ---
        cur.execute("CREATE TABLE em (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        rows = [("2026-01-01 00:00:00", "SYM01", 1)] * 20000
        cur.executemany("INSERT INTO em VALUES (%s,%s,%s)", rows[:1000])  # warmup
        t0 = time.time()
        cur.executemany("INSERT INTO em VALUES (%s,%s,%s)", rows)
        el = time.time() - t0
        cur.execute("SELECT count(*) FROM em")
        n = cur.fetchone()[0]
        em_ops = 20000 / el
        print(f"{label} executemany: N=20000 rows_in_table={n} elapsed={el:.2f}s ops={em_ops:.0f}/s", flush=True)
        # --- Probe I: information_schema role filter (N=2 tables examined) ---
        cur.execute("CREATE TABLE t (id LONG)")
        cur.execute("CREATE TABLE secret_t (id LONG, secret_col TEXT)")
        cur.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
        cur.execute("GRANT SELECT ON t TO alice")
        cur.execute("SET ROLE alice")
        try:
            cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='public' ORDER BY table_name")
            names = [r[0] for r in cur.fetchall()]
        except Exception as e:
            names = [f"ERR {e}"]
        cur.execute("RESET ROLE")
        print(f"{label} info_schema as alice: N=2 tables_examined visible={names}", flush=True)
        leak = "secret_t" in names
        granted = "t" in names
        print(f"{label} info_schema leak={leak} granted_visible={granted}", flush=True)
        return em_ops, leak, granted
    finally:
        p.terminate()
        try: p.wait(timeout=10)
        except Exception: p.kill()
        shutil.rmtree(data, ignore_errors=True)

f_ops, f_leak, f_grant = run(FIXED, "fixed")
b_ops, b_leak, b_grant = run(BROKEN, "broken")
print(f"SUMMARY fixed_ops={f_ops:.0f} broken_ops={b_ops:.0f} ratio={b_ops/f_ops:.2f}")
print(f"SUMMARY fixed_leak={f_leak} broken_leak={b_leak} fixed_granted={f_grant} broken_granted={b_grant}")
ok_e = b_ops < 0.7 * f_ops
ok_i = b_leak and not f_leak and f_grant and b_grant
print(f"NEGCTRL executemany_discriminates={ok_e} info_schema_discriminates={ok_i}")
print("NEGCTRL DONE" if (ok_e and ok_i) else "NEGCTRL INCONCLUSIVE")
