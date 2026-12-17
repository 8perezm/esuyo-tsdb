#!/usr/bin/env python3
"""Check whether a benign ALTER ROLE on the virtual bootstrap wipes its
password (availability divergence vs PG). Fresh ES 22112 / PG 22100."""
import os, shutil, subprocess, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util9 import *

ES = 22112
PG = 22100
PW = "Role9!Passw0rd1"
R = Res()
ROOT = os.path.expanduser("~/bench/wt-review-roles8-srv")
BIN = ROOT + "/target/release/esuyo-server"
DD = ROOT + "/run9/es_materialize"
shutil.rmtree(DD, ignore_errors=True)
os.makedirs(DD)
log = open(DD + ".log", "w")
p = subprocess.Popen(["timeout", "300", BIN, "--data-dir", DD, "--listen", "127.0.0.1:%d" % ES,
                      "--auth", "scram", "--user", "esuyo",
                      "--password-file", ROOT + "/run9/es_pw", "--repl-listen", "off"],
                     stdout=log, stderr=subprocess.STDOUT)
try:
    if not wait_port(ES, p):
        raise RuntimeError("server did not start")
    def es(user="esuyo", pw="bootpw"):
        return conn(ES, user, pw)
    # prove bootstrap login before
    c = es(); R.fact("mat", "before_login", ("ok", "connected") if run(c, "SELECT 1")[0] == "ok" else run(c, "SELECT 1"), "ok"); c.close()
    c = es(); r = run(c, "ALTER ROLE esuyo CONNECTION LIMIT 7"); R.fact("mat", "alter_connlimit", r, "ok"); c.close()
    # after: configured password must still work (PG parity expectation)
    try:
        c = es(); r = run(c, "SELECT 1"); c.close()
        after = ("ok", "connected")
    except Exception as e:
        after = ("err", type(e).__name__, str(e).split("\n")[0][:120])
    R.fact("mat", "after_login_configured_pw", after, "ok")
    # create another superuser before/after? use bootstrap only here; check pg_authid column
    try:
        c = es(); r = run(c, "SELECT rolname,rolpassword IS NULL FROM pg_authid WHERE rolname='esuyo'")
        R.info("mat", "pg_authid", r); c.close()
    except Exception as e:
        R.info("mat", "pg_authid_unavailable", str(e)[:120])

    # PG oracle differential
    def pg(user="miguel"):
        return conn(PG, user, db="postgres")
    pgsuper = pg()
    run(pgsuper, "DROP ROLE IF EXISTS pgmat")
    run(pgsuper, "CREATE ROLE pgmat LOGIN SUPERUSER PASSWORD 'Mat9!Passw0rd'")
    pgsuper.close()
    c = conn(PG, "pgmat", "Mat9!Passw0rd", db="postgres")
    R.fact("mat", "pg_before_login", run(c, "SELECT 1"), "ok"); c.close()
    c = pg("pgmat") if False else conn(PG, "pgmat", "Mat9!Passw0rd", db="postgres")
    r = run(c, "ALTER ROLE pgmat CONNECTION LIMIT 7")
    R.fact("mat", "pg_alter_connlimit", r, "ok"); c.close()
    try:
        c = conn(PG, "pgmat", "Mat9!Passw0rd", db="postgres")
        R.fact("mat", "pg_after_login", run(c, "SELECT 1"), "ok"); c.close()
    except Exception as e:
        R.fact("mat", "pg_after_login", ("err", type(e).__name__), "ok")
finally:
    p.terminate()
    try: p.wait(timeout=8)
    except Exception: p.kill()
    log.close()
R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "probe9_materialize.json"))
