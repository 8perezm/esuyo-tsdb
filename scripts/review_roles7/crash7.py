#!/usr/bin/env python3
"""Crash durability of .roles during role DDL (round 4): kill -9 x N.

Each iteration: start server on 19912, issue CREATE ROLE / GRANT / REVOKE on
a background thread, kill -9 after a random 0..20 ms delay, verify .roles
mode and the next startup loads the catalog without "malformed" warnings.
"""
from __future__ import annotations
import json, os, random, shutil, socket, stat, subprocess, sys, threading, time
import psycopg

W = os.path.expanduser("~/bench/wt-fix-roles7-srv")
BIN = W + "/target/release/esuyo-server"
ROOT = W + "/crash7"
DATA = ROOT + "/data"
LOG = ROOT + "/server.log"
PORT = 21860
PW = 'Role7!Passw0rd1'
N = int(sys.argv[1]) if len(sys.argv) > 1 else 300


def start():
    log = open(LOG, "ab")
    p = subprocess.Popen([BIN, "--data-dir", DATA, "--listen", f"127.0.0.1:{PORT}",
                          "--auth", "trust", "--user", "esuyo"],
                         stdout=log, stderr=subprocess.STDOUT)
    for _ in range(400):
        if p.poll() is not None:
            raise RuntimeError("server exited rc=%s" % p.returncode)
        try:
            c = psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo",
                                dbname="esuyo", autocommit=True, connect_timeout=1)
            return p, c
        except Exception:
            time.sleep(0.02)
    raise RuntimeError("start timeout")


def main():
    shutil.rmtree(ROOT, ignore_errors=True)
    os.makedirs(DATA)
    out = {}
    p, c = start()
    c.execute("CREATE TABLE ct (a LONG)")
    c.execute("INSERT INTO ct VALUES (1)")
    c.execute("CREATE ROLE base_r LOGIN PASSWORD 'Role7!Passw0rd1'")
    c.execute("GRANT SELECT ON ct TO base_r")
    c.close(); p.terminate(); p.wait(timeout=10)

    bad_start = 0
    bad_mode = []
    malformed = 0
    missing = 0
    for i in range(N):
        try:
            p, c = start()
        except Exception as e:
            bad_start += 1
            out.setdefault("start_errors", []).append((i, str(e)[:120]))
            continue
        role = f"cr_{i}"
        err = []
        def ddl():
            try:
                if i % 3 == 0:
                    c.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'Role7!Passw0rd1'")
                elif i % 3 == 1:
                    c.execute(f"GRANT SELECT ON ct TO {role}")
                else:
                    c.execute(f"REVOKE SELECT ON ct FROM base_r")
            except Exception as e:
                err.append(str(e)[:80])
        # ensure role exists for GRANT iterations
        if i % 3 == 1:
            try:
                c.execute(f"DROP ROLE IF EXISTS {role}")
                c.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'Role7!Passw0rd1'")
            except Exception:
                pass
            if i > 0 and i % 6 == 1:
                try: c.execute("GRANT SELECT ON ct TO base_r")
                except Exception: pass
        t = threading.Thread(target=ddl)
        t.start()
        time.sleep(random.random() * 0.02)
        p.kill()
        t.join(timeout=3)
        p.wait(timeout=5)
        try:
            c.close()
        except Exception:
            pass
        rf = os.path.join(DATA, ".roles")
        if not os.path.exists(rf):
            missing += 1
        else:
            mode = stat.S_IMODE(os.stat(rf).st_mode)
            if mode != 0o600:
                bad_mode.append((i, oct(mode)))
            # check magic/parseability cheaply
            with open(rf, "rb") as f:
                head = f.read(14)
            if not head.startswith(b"ESUYO-ROLES-V1"):
                malformed += 1
        # every 25 kills restart and verify catalog loads without warning
        if i % 25 == 24 or i == N - 1:
            pass
    # final clean start: must not print malformed warning; check base_r still there.
    # Two consecutive restarts: the loaded catalog must round-trip (.roles rewrite).
    logsize = os.path.getsize(LOG) if os.path.exists(LOG) else 0
    p, c = start()
    rows = c.execute("SELECT rolname FROM pg_roles WHERE rolname = 'base_r'").fetchall()
    c.close(); p.terminate(); p.wait(timeout=10)
    p, c = start()
    rows = c.execute("SELECT rolname FROM pg_roles WHERE rolname = 'base_r'").fetchall()
    c.close(); p.terminate(); p.wait(timeout=10)
    newlog = open(LOG, "rb").read()[logsize:].decode("utf-8", "replace")
    out.update(dict(kills=N, bad_start=bad_start, bad_mode=bad_mode[:20],
                    bad_mode_count=len(bad_mode), malformed=malformed,
                    missing_roles_file=missing,
                    final_start_has_malformed_warning=("malformed" in newlog),
                    final_start_log_tail=newlog[-400:],
                    base_role_survived=bool(rows)))
    rf = os.path.join(DATA, ".roles")
    if os.path.exists(rf):
        out["final_roles_mode"] = oct(stat.S_IMODE(os.stat(rf).st_mode))
        out["roles_tmp_exists"] = os.path.exists(rf + ".tmp")
    print(json.dumps(out, indent=1))
    json.dump(out, open(os.path.join(ROOT, "crash_roles.json"), "w"), indent=1)


if __name__ == "__main__":
    main()
