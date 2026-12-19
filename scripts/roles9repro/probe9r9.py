#!/usr/bin/env python3
"""R9-1 live probe: configured bootstrap password keeps working after
non-password ALTER ROLEs on the virtual bootstrap, via PG port and
via gateway. Ports: fresh ES 21854, gateway rig 21858/21856 (setup8_gw)."""
import os, shutil, subprocess, sys, time
import psycopg

ROOT = os.path.expanduser("~/bench/wt-fix-roles7-srv")
BIN = ROOT + "/target/release/esuyo-server"
DD = ROOT + "/run9/mat54"
ES = 21854
fails = []

def conn(port, user="esuyo", pw="bootpw"):
    return psycopg.connect(host="127.0.0.1", port=port, user=user, password=pw,
                           dbname="esuyo", autocommit=True, connect_timeout=10)

def check(label, fn):
    try:
        fn()
        print("PASS", label, flush=True)
    except Exception as e:
        print("FAIL", label, type(e).__name__, str(e).split("\n")[0][:150], flush=True)
        fails.append(label)

def login_and_alter(port, tag):
    c = conn(port)
    c.cursor().execute("SELECT 1").fetchone()
    c.close()
    print("PASS", tag + " login before ALTERs", flush=True)
    c = conn(port)
    cur = c.cursor()
    for sql in ("ALTER ROLE esuyo CONNECTION LIMIT 7",
                "ALTER ROLE esuyo VALID UNTIL 'infinity'",
                "ALTER ROLE esuyo SET statement_timeout = '1s'"):
        cur.execute(sql)
    c.close()
    c = conn(port)  # configured password must still work
    c.cursor().execute("SELECT 1").fetchone()
    c.close()
    print("PASS", tag + " login after ALTERs", flush=True)

# --- PG port, fresh server ---
shutil.rmtree(DD, ignore_errors=True)
os.makedirs(DD)
open(ROOT + "/run9/es_pw", "w").write("bootpw\n")
log = open(DD + ".log", "w")
p = subprocess.Popen(["timeout", "300", BIN, "--data-dir", DD, "--listen", f"127.0.0.1:{ES}",
                      "--auth", "scram", "--user", "esuyo",
                      "--password-file", ROOT + "/run9/es_pw", "--repl-listen", "off"],
                     stdout=log, stderr=subprocess.STDOUT)
try:
    for _ in range(100):
        try:
            conn(ES).close(); break
        except Exception:
            time.sleep(0.2)
    check("pgport alter+relogin", lambda: login_and_alter(ES, "pgport"))
    def wrong():
        try:
            conn(ES, pw="wrongpw").close()
        except Exception as e:
            assert "password authentication failed" in str(e), e
            return
        raise AssertionError("wrong password accepted")
    check("pgport wrong pw refused 28P01", wrong)
finally:
    p.terminate()
    try: p.wait(timeout=8)
    except Exception: p.kill()
    log.close()

# --- Gateway rig (21858 gw / 21856 leader; setup8_gw must be running) ---
check("gateway alter+relogin", lambda: login_and_alter(21858, "gateway"))
check("leader direct after gateway ALTERs", lambda: login_and_alter(21856, "leader"))
print("RESULT", "FAIL" if fails else "ALL_PASS", fails)
sys.exit(1 if fails else 0)
