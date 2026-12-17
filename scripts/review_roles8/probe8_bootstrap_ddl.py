#!/usr/bin/env python3
"""CREATEROLE vs the *virtual* bootstrap superuser: password (known),
RENAME and DROP, on a fresh standalone server."""
import sys, os, subprocess, time, shutil
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util8 import *

R = Res()
ROOT = os.path.expanduser("~/bench/wt-review-roles7-srv")
BIN = ROOT + "/target/release/esuyo-server"
PORT = 22020
DD = ROOT + "/run8/bpo"
shutil.rmtree(DD, ignore_errors=True); os.makedirs(DD)
log = open(DD+"/srv.log", "w")
p = subprocess.Popen([BIN,"--data-dir",DD,"--listen",f"127.0.0.1:{PORT}",
                      "--auth","scram","--user","esuyo","--repl-listen","off",
                      "--password-file",ROOT+"/run8/es_pw"],
                     stdout=log,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL)
def conn(u="esuyo",pw="bootpw"):
    return psycopg.connect(f"host=127.0.0.1 port={PORT} user={u} password={pw} dbname=esuyo connect_timeout=4",autocommit=True)
try:
    for _ in range(120):
        try: conn().close(); break
        except Exception: time.sleep(.1)
    e = conn()
    run(e, "CREATE ROLE cr LOGIN CREATEROLE PASSWORD 'Role7!Passw0rd1'")
    e.close()
    c = conn("cr", "Role7!Passw0rd1")
    R.info("bddl", "createrole_rename_bootstrap",
           run(c, "ALTER ROLE esuyo RENAME TO esuyo_hacked"))
    R.info("bddl", "createrole_drop_bootstrap",
           run(c, "DROP ROLE IF EXISTS esuyo"))
    R.info("bddl", "createrole_alter_bootstrap_set",
           run(c, "ALTER ROLE esuyo SET statement_timeout='1s'"))
    c.close()
    # can original superuser still log in?
    try:
        o = conn("esuyo", "bootpw"); R.info("bddl", "original_superuser_still_logs_in", ("ok","connected")); o.close()
    except Exception as ex:
        R.info("bddl", "original_superuser_still_logs_in", "FAILED "+str(ex)[:120])
finally:
    p.terminate()
    try: p.wait(timeout=8)
    except Exception: p.kill(); p.wait(timeout=5)
    log.close()
R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "probe8_bootstrap_ddl.json"))
