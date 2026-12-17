#!/usr/bin/env python3
"""Inject a .roles persist failure (EISDIR on the tmp path) and check that
the DDL surfaces the error AND rolls back the in-memory catalog (roles7 fix)."""
import sys, os, subprocess, time, shutil
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util8 import *

R = Res()
ROOT = os.path.expanduser("~/bench/wt-review-roles7-srv")
BIN = os.path.join(ROOT, "target/release/esuyo-server")
PORT = 22018
DD = os.path.join(ROOT, "run8/persist")
shutil.rmtree(DD, ignore_errors=True)
os.makedirs(DD, exist_ok=True)
log = open(os.path.join(DD, "srv.log"), "w")
p = subprocess.Popen([BIN, "--data-dir", DD, "--listen", f"127.0.0.1:{PORT}",
                      "--auth", "scram", "--user", "esuyo",
                      "--password-file", os.path.join(ROOT, "run8/es_pw"),
                      "--repl-listen", "off"], stdout=log, stderr=subprocess.STDOUT,
                     stdin=subprocess.DEVNULL)
def conn():
    return psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo password=bootpw dbname=esuyo connect_timeout=4", autocommit=True)
try:
    for _ in range(120):
        try: conn().close(); break
        except Exception:
            if p.poll() is not None: break
            time.sleep(0.1)
    e = conn()
    # inject failure: .roles.tmp as a directory
    tmppath = os.path.join(DD, ".roles.tmp")
    os.makedirs(tmppath, exist_ok=True)
    r = run(e, "CREATE ROLE pfail LOGIN PASSWORD 'Role7!Passw0rd1'")
    R.info("persist", "create_role_with_eisdir", r)
    chk = run(e, "SELECT rolname FROM pg_roles WHERE rolname='pfail'")
    R.fact("persist", "rolled_back_in_memory", chk, "ok" if chk[1] == [] else "err",
           "expected no pfail row; got %s" % chk[1])
    # also a table-create owner hook under failure
    r2 = run(e, "CREATE TABLE pf_t (a int)")
    R.info("persist", "create_table_with_eisdir", r2)
    # remove injection; retry
    shutil.rmtree(tmppath, ignore_errors=True)
    r3 = run(e, "CREATE ROLE pfail LOGIN PASSWORD 'Role7!Passw0rd1'")
    R.fact("persist", "create_role_after_fix", r3, "ok")
    chk2 = run(e, "SELECT rolname FROM pg_roles WHERE rolname='pfail'")
    R.fact("persist", "role_present_after_fix", chk2, "ok" if chk2[1] == [('pfail',)] else "err")
    e.close()
finally:
    p.terminate()
    try: p.wait(timeout=8)
    except Exception:
        p.kill(); p.wait(timeout=5)
    log.close()
R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "probe8_persist.json"))
