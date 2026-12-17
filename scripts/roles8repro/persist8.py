#!/usr/bin/env python3
"""R8: .roles persist-failure injection. Each failure (ENOSPC via
/dev/full tmp link, directory in place of .roles, read-only data
dir) must surface as an error on the role DDL AND roll the catalog
back (role absent, login impossible); a later good DDL persists
across restart."""
import os, shutil, subprocess, sys, time
import psycopg

ROOT = os.path.expanduser("~/bench/wt-fix-roles7-srv")
BIN = os.path.join(ROOT, "target/release/esuyo-server")
DD = os.path.join(ROOT, "run8/persist")
PORT = 21861
PW = "Str0ng!Passw0rd"

def start():
    log = open(os.path.join(ROOT, "run8/persist.log"), "ab")
    p = subprocess.Popen([BIN, "--data-dir", DD, "--listen", f"127.0.0.1:{PORT}",
                          "--auth", "trust", "--user", "esuyo", "--repl-listen", "off"],
                         stdout=log, stderr=subprocess.STDOUT)
    for _ in range(200):
        if p.poll() is not None:
            raise RuntimeError(f"server exited rc={p.returncode}")
        try:
            c = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo connect_timeout=2", autocommit=True)
            c.close(); return p
        except Exception:
            time.sleep(0.1)
    raise RuntimeError("server did not come up")

def conn(user="esuyo"):
    return psycopg.connect(f"host=127.0.0.1 port={PORT} user={user} dbname=esuyo connect_timeout=3", autocommit=True)

def run(c, sql):
    try:
        cur = c.cursor(); cur.execute(sql)
        if cur.description:
            return ("ok", [tuple(str(x) for x in r) for r in cur.fetchall()])
        return ("ok", cur.statusmessage or "")
    except Exception as e:
        return ("err", getattr(e, "sqlstate", None) or type(e).__name__, str(e).split("\n")[0][:160])

def stop(p):
    p.terminate()
    try: p.wait(timeout=8)
    except Exception: p.kill(); p.wait(timeout=5)

shutil.rmtree(DD, ignore_errors=True)
results = []
def check(label, cond, detail=""):
    results.append((label, "PASS" if cond else "FAIL", detail))
    print(f"{'PASS' if cond else 'FAIL'} {label} {detail}", flush=True)

p = start()
c = conn()
r = run(c, f"CREATE ROLE base1 LOGIN PASSWORD '{PW}'")
check("baseline_create", r[0] == "ok", str(r))

# A: ENOSPC - .roles.tmp symlinked to /dev/full
tmp = os.path.join(DD, ".roles.tmp")
try: os.unlink(tmp)
except FileNotFoundError: pass
os.symlink("/dev/full", tmp)
r = run(c, f"CREATE ROLE enospc1 LOGIN PASSWORD '{PW}'")
check("enospc_create_refused", r[0] == "err", str(r))
r = run(c, "SELECT rolname FROM pg_roles WHERE rolname='enospc1'")
check("enospc_rolled_back", r[0] == "ok" and r[1] == [], str(r))
os.unlink(tmp)

# B: directory in place of .roles file
os.rename(os.path.join(DD, ".roles"), os.path.join(DD, ".roles.saved"))
os.mkdir(os.path.join(DD, ".roles"))
r = run(c, f"CREATE ROLE dirfile1 LOGIN PASSWORD '{PW}'")
check("dirfile_create_refused", r[0] == "err", str(r))
r = run(c, "SELECT rolname FROM pg_roles WHERE rolname='dirfile1'")
check("dirfile_rolled_back", r[0] == "ok" and r[1] == [], str(r))
os.rmdir(os.path.join(DD, ".roles"))
os.rename(os.path.join(DD, ".roles.saved"), os.path.join(DD, ".roles"))

# C: read-only data directory (tmp creation fails)
os.chmod(DD, 0o555)
try:
    r = run(c, f"CREATE ROLE rodir1 LOGIN PASSWORD '{PW}'")
finally:
    os.chmod(DD, 0o755)
check("rodir_create_refused", r[0] == "err", str(r))
r = run(c, "SELECT rolname FROM pg_roles WHERE rolname='rodir1'")
check("rodir_rolled_back", r[0] == "ok" and r[1] == [], str(r))

# D: good DDL works again and persists
r = run(c, f"CREATE ROLE after1 LOGIN PASSWORD '{PW}'")
check("after_create_ok", r[0] == "ok", str(r))
c.close()
for blocked in ("enospc1", "dirfile1", "rodir1"):
    try:
        conn(blocked).close()
        check(f"login_{blocked}_refused", False, "connected!")
    except Exception:
        check(f"login_{blocked}_refused", True)
try:
    conn("after1").close(); check("login_after1_ok", True)
except Exception as e:
    check("login_after1_ok", False, str(e)[:120])
stop(p)

p = start()
c = conn()
r = run(c, "SELECT rolname FROM pg_roles WHERE rolname IN ('after1','enospc1','dirfile1','rodir1','base1') ORDER BY 1")
names = [row[0] for row in r[1]] if r[0] == "ok" else []
check("restart_catalog", names == ["after1", "base1"], str(names))
c.close(); stop(p)
bad = [x for x in results if x[1] == "FAIL"]
print("SUMMARY", "PASS" if not bad else f"FAIL {bad}")
sys.exit(1 if bad else 0)
