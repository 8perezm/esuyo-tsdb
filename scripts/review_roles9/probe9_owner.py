#!/usr/bin/env python3
"""OWNER TO the bootstrap superuser by a CREATEROLE owner: must be denied
by the effective-target check, not just by 'must be owner'. Port 22114."""
import os, shutil, subprocess, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util9 import *

R = Res()
ROOT = os.path.expanduser("~/bench/wt-review-roles8-srv")
BIN = ROOT + "/target/release/esuyo-server"
DD = ROOT + "/run9/es_owner"
PORT = 22114
PW = "Role9!Passw0rd1"
shutil.rmtree(DD, ignore_errors=True); os.makedirs(DD)
log = open(DD + ".log", "w")
p = subprocess.Popen(["timeout", "180", BIN, "--data-dir", DD, "--listen", "127.0.0.1:%d" % PORT,
                      "--auth", "scram", "--user", "esuyo", "--password-file",
                      ROOT + "/run9/es_pw", "--repl-listen", "off"],
                     stdout=log, stderr=subprocess.STDOUT)
try:
    if not wait_port(PORT, p):
        raise RuntimeError("start failed")
    e = conn(PORT, "esuyo", "bootpw")
    R.fact("owner", "create_cr", run(e, "CREATE ROLE cro LOGIN CREATEROLE PASSWORD '%s'" % PW), "ok")
    e.close()
    c = conn(PORT, "cro", PW)
    R.fact("owner", "cr_creates_table", run(c, "CREATE TABLE owned9(a int)"), "ok")
    for label, sql in [("owner_to_bootstrap", "ALTER TABLE owned9 OWNER TO esuyo"),
                       ("owner_to_second", "ALTER TABLE owned9 OWNER TO cro")]:
        R.info("owner", label, run(c, sql))
    c.close()
    # PG differential: CREATEROLE role cannot transfer ownership to a superuser
    pg = conn(22100, "miguel", db="postgres")
    run(pg, "DROP OWNED BY pgcr9"); run(pg, "DROP ROLE IF EXISTS pgcr9")
    run(pg, "CREATE ROLE pgcr9 LOGIN CREATEROLE PASSWORD '%s'" % PW)
    pg.close()
    c = conn(22100, "pgcr9", PW, db="postgres")
    R.info("owner", "pg_cr_creates_table", run(c, "CREATE TABLE owned9(a int)"))
    R.info("owner", "pg_owner_to_superuser", run(c, "ALTER TABLE owned9 OWNER TO miguel"))
    c.close()
finally:
    p.terminate()
    try: p.wait(timeout=8)
    except Exception: p.kill()
    log.close()
R.save(ROOT + "/review9/probe9_owner.json")
