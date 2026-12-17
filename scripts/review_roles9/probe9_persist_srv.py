#!/usr/bin/env python3
"""R8-4 server/WAL-mode .roles failure injection: stop server, replace
.roles with a directory or read-only dir, restart, observe startup/DDL,
then restore and confirm recovery. Port 22113."""
import os, shutil, stat, subprocess, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util9 import *

R = Res()
ROOT = os.path.expanduser("~/bench/wt-review-roles8-srv")
BIN = ROOT + "/target/release/esuyo-server"
DD = ROOT + "/run9/es_persist"
PORT = 22113
shutil.rmtree(DD, ignore_errors=True)
os.makedirs(DD)

def start():
    log = open(DD + ".log", "ab")
    p = subprocess.Popen(["timeout", "180", BIN, "--data-dir", DD,
                          "--listen", "127.0.0.1:%d" % PORT, "--auth", "scram",
                          "--user", "esuyo", "--password-file", ROOT + "/run9/es_pw",
                          "--repl-listen", "off"], stdout=log, stderr=subprocess.STDOUT)
    if not wait_port(PORT, p):
        p.terminate()
        try: p.wait(timeout=5)
        except Exception: p.kill()
        log.close()
        return None, log
    return p, log

def stop(p, log):
    if p is not None:
        p.terminate()
        try: p.wait(timeout=8)
        except Exception: p.kill()
    log.close()

p, log = start()
if p is None:
    print("INITIAL START FAILED", open(DD + ".log").read()[-600:])
    sys.exit(1)
c = conn(PORT, "esuyo", "bootpw")
R.fact("persist", "baseline_create", run(c, "CREATE ROLE keep9 LOGIN PASSWORD 'Role9!Passw0rd1'"), "ok")
stop(p, log)

# case 1: directory in place of .roles at restart/replay
rf = DD + "/.roles"
if os.path.isfile(rf):
    os.rename(rf, rf + ".saved")
os.makedirs(rf, exist_ok=True)
p, log = start()
if p is None:
    R.fact("persist", "dir_restart_starts", ("err", "no-listener", ""), "ok")
else:
    R.fact("persist", "dir_restart_starts", ("ok", "listening"), "ok")
    c = conn(PORT, "esuyo", "bootpw")
    R.info("persist", "dir_restart_role_visible", run(c, "SELECT rolname FROM pg_roles WHERE rolname='keep9'"))
    R.info("persist", "dir_restart_new_ddl", run(c, "CREATE ROLE afterdir9 LOGIN PASSWORD 'Role9!Passw0rd1'"))
    stop(p, log)
shutil.rmtree(rf, ignore_errors=True)
if os.path.exists(rf + ".saved"):
    os.rename(rf + ".saved", rf)

# case 2: read-only data dir at restart
os.chmod(DD, 0o555)
p, log = start()
if p is None:
    R.fact("persist", "rodir_restart_starts", ("err", "no-listener", ""), "ok")
else:
    R.fact("persist", "rodir_restart_starts", ("ok", "listening"), "ok")
    c = conn(PORT, "esuyo", "bootpw")
    R.info("persist", "rodir_new_ddl", run(c, "CREATE ROLE afterro9 LOGIN PASSWORD 'Role9!Passw0rd1'"))
    stop(p, log)
os.chmod(DD, 0o755)

# final: normal restart, DDL works, .roles valid
p, log = start()
if p is not None:
    c = conn(PORT, "esuyo", "bootpw")
    R.fact("persist", "final_new_ddl", run(c, "CREATE ROLE final9 LOGIN PASSWORD 'Role9!Passw0rd1'"), "ok")
    R.info("persist", "final_roles_head", open(rf, "rb").read(14) if os.path.exists(rf) else "NO FILE")
    stop(p, log)
v = subprocess.run([BIN, "admin", "verify-data", DD], capture_output=True, text=True, timeout=120)
R.fact("persist", "verify_data", ("ok" if v.returncode == 0 else "err", v.returncode), "ok")
R.save(ROOT + "/review9/probe9_persist_srv.json")
