#!/usr/bin/env python3
"""First-day drill: INSERT, kill -9 own server PID, restart, verify-data, compare counts."""
import os, pathlib, shutil, subprocess, sys, time
import psycopg

BIN = sys.argv[1] if len(sys.argv) > 1 else os.path.expanduser("~/bench/wt-job9-srv/target/release/esuyo-server")
W = pathlib.Path(os.path.expanduser("~/bench/wt-job9-srv/kill9-drill")).resolve()
shutil.rmtree(W, ignore_errors=True)
W.mkdir(parents=True)
D = W / "data"
PORT = 22642
CS = f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo password=DrillPassw0rd! connect_timeout=5"


def start():
    log = open(W / "server.log", "ab")
    p = subprocess.Popen([str(BIN), "--data-dir", str(D), "--listen", f"127.0.0.1:{PORT}",
                          "--auth", "scram", "--password-file", str(W / "pw.txt"),
                          "--wal-sync", "batch"], stdout=log, stderr=log)
    t0 = time.time()
    while time.time() - t0 < 60:
        try:
            with psycopg.connect(CS, autocommit=True) as c:
                c.execute("SELECT 1")
            return p
        except Exception:
            time.sleep(0.2)
    raise SystemExit("server did not start")


(W / "pw.txt").write_text("DrillPassw0rd!\n")
os.chmod(W / "pw.txt", 0o600)
p = start()
print(f"started pid={p.pid}")
with psycopg.connect(CS, autocommit=True) as c:
    c.execute("CREATE TABLE t (ts TIMESTAMP, id BIGINT, v BIGINT)")
    c.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00',1,10),('2026-12-11 10:01:00',2,20),('2026-12-11 10:02:00',3,30)")
before = None
with psycopg.connect(CS, autocommit=True) as c:
    before = c.execute("SELECT COUNT(*), SUM(v) FROM t").fetchone()
print("before kill:", before)
p.kill()                       # SIGKILL our own PID only
p.wait(timeout=15)
print("killed pid", p.pid, "rc", p.returncode)
p = start()
print("restarted pid", p.pid)
r = subprocess.run([str(BIN), "admin", "verify-data", str(D)], capture_output=True, text=True, timeout=120)
print("verify-data rc=", r.returncode, (r.stdout + r.stderr).strip()[-300:])
with psycopg.connect(CS, autocommit=True) as c:
    after = c.execute("SELECT COUNT(*), SUM(v) FROM t").fetchone()
print("after restart:", after)
print("DRILL", "PASS" if before == after and r.returncode == 0 else "FAIL")
if p.poll() is None:
    p.terminate()
    try: p.wait(timeout=20)
    except Exception: p.kill(); p.wait(timeout=10)
shutil.rmtree(W, ignore_errors=True)
