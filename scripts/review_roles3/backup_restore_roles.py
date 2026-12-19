"""Backup/restore of the role catalog: does a role + its grant survive an
offline backup/restore onto a fresh node? Then does dropping a stale .roles
into a restored tree behave sanely?

Run: PYTHONPATH=$HOME/bench/pyclient timeout 120 python3 backup_restore_roles.py
"""
from __future__ import annotations
import json, os, shutil, subprocess, sys, time
import psycopg

W = os.path.expanduser("~/bench/wt-review-roles3-srv")
BIN = W + "/target/release/esuyo-server"


def start(dirn, port):
    srv = subprocess.Popen([BIN, "--data-dir", dirn, "--listen", "127.0.0.1:%d" % port,
                            "--auth", "trust", "--user", "esuyo"],
                           stdout=open(dirn + ".log", "w"), stderr=subprocess.STDOUT)
    for _ in range(100):
        try:
            c = psycopg.connect(host="127.0.0.1", port=port, user="esuyo",
                                dbname="esuyo", connect_timeout=1)
            c.close(); return srv
        except Exception:
            time.sleep(0.1)
    raise RuntimeError("server did not start: " + dirn)


def stop(srv):
    srv.terminate()
    try:
        srv.wait(timeout=10)
    except subprocess.TimeoutExpired:
        srv.kill(); srv.wait()


def main():
    root = W + "/br"
    shutil.rmtree(root, ignore_errors=True)
    os.makedirs(root)
    d1, b1, d2 = root + "/d1", root + "/b1", root + "/d2"
    out = {}
    s = start(d1, 19961)
    try:
        c = psycopg.connect(host="127.0.0.1", port=19961, user="esuyo", dbname="esuyo",
                            autocommit=True, connect_timeout=5)
        c.execute("CREATE TABLE bt (a LONG)")
        c.execute("INSERT INTO bt VALUES (1)")
        c.execute("CREATE ROLE rr LOGIN PASSWORD 'x'")
        c.execute("GRANT SELECT ON bt TO rr")
        c.close()
    finally:
        stop(s)

    bk = subprocess.run([BIN, "admin", "backup", d1, b1],
                        capture_output=True, text=True, timeout=60)
    out["backup"] = (bk.returncode, (bk.stdout + bk.stderr).strip()[-300:])
    rs = subprocess.run([BIN, "admin", "restore", b1, d2],
                        capture_output=True, text=True, timeout=60)
    out["restore"] = (rs.returncode, (rs.stdout + rs.stderr).strip()[-300:])

    if rs.returncode == 0:
        s = start(d2, 19962)
        try:
            for who in ("esuyo", "rr"):
                try:
                    c = psycopg.connect(host="127.0.0.1", port=19962, user=who,
                                        password="x", dbname="esuyo", autocommit=True,
                                        connect_timeout=5)
                    rows = c.execute("SELECT a FROM bt").fetchall()
                    out[who + "_select_after_restore"] = "ok " + str(rows)
                    c.close()
                except Exception as e:
                    out[who + "_select_after_restore"] = "err " + str(e)[:160]
        finally:
            stop(s)

    print(json.dumps(out, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
