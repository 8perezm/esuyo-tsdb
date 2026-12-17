#!/usr/bin/env python3
"""Round-9 skipped items: 100-round role DDL/login race and 100x kill-9
during role DDL, then verify-data rc 0 and logins. Port 22111."""
import json, os, random, shutil, signal, socket, stat, subprocess, sys, threading, time
import psycopg

ROOT = os.path.expanduser("~/bench/wt-review-roles8-srv")
BIN = ROOT + "/target/release/esuyo-server"
W = ROOT + "/run9/stress"
DATA = W + "/data"
PORT = 22111
PW = "Role9!Passw0rd1"
BOOT = "bootpw"
N = int(sys.argv[1]) if len(sys.argv) > 1 else 100
ROUNDS = int(sys.argv[2]) if len(sys.argv) > 2 else 100
out = {"race": [], "crash": {}}


def wait(port, proc, timeout=25):
    end = time.time() + timeout
    while time.time() < end:
        if proc.poll() is not None:
            raise RuntimeError("died port=%d rc=%s" % (port, proc.returncode))
        try:
            s = socket.create_connection(("127.0.0.1", port), 0.4); s.close()
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError("port %d never up" % port)


def es_conn(user="esuyo", pw=BOOT, timeout=4):
    return psycopg.connect(host="127.0.0.1", port=PORT, user=user, password=pw,
                           dbname="esuyo", autocommit=True, connect_timeout=timeout)


def run(c, sql):
    try:
        c.execute(sql)
        return ("ok", "")
    except Exception as e:
        return ("err", (getattr(e, "sqlstate", None) or "?") + ":" + str(e).split("\n")[0][:90])


def start(trust=False):
    os.makedirs(DATA, exist_ok=True)
    pwf = W + "/pw"
    open(pwf, "w").write(BOOT)
    log = open(W + "/srv.log", "ab")
    args = ["timeout", "1200", BIN, "--data-dir", DATA, "--listen", "127.0.0.1:%d" % PORT,
            "--auth", "trust" if trust else "scram", "--user", "esuyo"]
    if not trust:
        args += ["--password-file", pwf]
    p = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
    wait(PORT, p)
    return p, log


def main():
    shutil.rmtree(W, ignore_errors=True)
    os.makedirs(DATA)
    p, log = start()
    c = es_conn()
    for st in ("CREATE TABLE t_race (a LONG)", "INSERT INTO t_race VALUES (1)",
               "CREATE ROLE base_r LOGIN PASSWORD '%s'" % PW,
               "GRANT SELECT ON t_race TO base_r"):
        run(c, st)
    c.close(); p.terminate(); p.wait(timeout=10); log.close()

    # ---- 100 rounds of concurrent DDL + logins ----
    p, log = start()
    for rd in range(ROUNDS):
        errs, done = [], []
        prefix = "rr%d_" % rd
        def worker(i):
            try:
                cc = es_conn()
                for k in range(3):
                    r = run(cc, "CREATE ROLE %s%d_%d LOGIN PASSWORD '%s'" % (prefix, i, k, PW))
                    if r[0] != "ok" and "duplicate" not in r[1].lower():
                        errs.append(r[1])
                cc.close(); done.append(i)
            except Exception as e:
                errs.append("conn:" + str(e)[:100])
        def login_loop():
            ok = 0
            for _ in range(20):
                try:
                    es_conn().close(); ok += 1
                except Exception:
                    pass
            return ok
        ths = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
        for t in ths: t.start()
        lt = threading.Thread(target=login_loop)
        lt.start(); lt.join(timeout=40)
        for t in ths: t.join(timeout=40)
        alive = sum(t.is_alive() for t in ths)
        c = es_conn()
        o = c.execute("SELECT rolname FROM pg_roles").fetchall()
        c.close()
        names = set(r[0] for r in o)
        missing = ["%s%d_%d" % (prefix, i, k) for i in range(10) for k in range(3)
                   if "%s%d_%d" % (prefix, i, k) not in names]
        out["race"].append(dict(rd=rd, errs=len(errs), nmiss=len(missing), alive=alive))
        if rd % 25 == 24 or rd == ROUNDS - 1:
            print("race round", rd, "errs", len(errs), "miss", len(missing), "alive", alive, flush=True)
        if errs or missing or alive:
            print("RACE FAIL", rd, errs[:2], missing[:5], flush=True)
            break
    p.terminate(); p.wait(timeout=10); log.close()

    # ---- 100x kill -9 during role DDL ----
    bad_start = 0; malformed = 0; missing = 0; bad_mode = []
    for i in range(N):
        try:
            p, log = start()
        except Exception as e:
            bad_start += 1
            out["crash"].setdefault("start_errors", []).append((i, str(e)[:100]))
            continue
        role = "cr9_%d" % i
        err = []
        def ddl():
            try:
                cc = es_conn()
                if i % 3 == 0:
                    run(cc, "CREATE ROLE %s LOGIN PASSWORD '%s'" % (role, PW))
                elif i % 3 == 1:
                    run(cc, "GRANT SELECT ON t_race TO %s" % role)
                else:
                    run(cc, "REVOKE SELECT ON t_race FROM base_r")
                cc.close()
            except Exception as e:
                err.append(str(e)[:80])
        t = threading.Thread(target=ddl)
        t.start()
        time.sleep(random.random() * 0.02)
        p.kill()
        t.join(timeout=4)
        p.wait(timeout=6)
        log.close()
        rf = DATA + "/.roles"
        if not os.path.exists(rf):
            missing += 1
        else:
            mode = stat.S_IMODE(os.stat(rf).st_mode)
            if mode != 0o600:
                bad_mode.append((i, oct(mode)))
            if not open(rf, "rb").read(14).startswith(b"ESUYO-ROLES-V1"):
                malformed += 1
        if i % 25 == 24 or i == N - 1:
            print("crash", i, "bad_start", bad_start, "malformed", malformed,
                  "missing", missing, flush=True)

    # final clean restart + verify-data + base role login
    p, log = start()
    c = es_conn()
    rows = c.execute("SELECT rolname FROM pg_roles WHERE rolname='base_r'").fetchall()
    c.close(); p.terminate(); p.wait(timeout=10); log.close()
    vd = subprocess.run([BIN, "admin", "verify-data", DATA],
                        capture_output=True, text=True, timeout=120)
    out["crash"].update(dict(kills=N, bad_start=bad_start, bad_mode=bad_mode[:20],
                             bad_mode_count=len(bad_mode), malformed=malformed,
                             missing_roles_file=missing,
                             base_role_survived=bool(rows),
                             verify_data_rc=vd.returncode,
                             verify_data_tail=(vd.stdout + vd.stderr)[-300:]))
    print("CRASH_SUMMARY", json.dumps(out["crash"]), flush=True)
    json.dump(out, open(W + "/stress9.json", "w"), indent=1)


if __name__ == "__main__":
    main()
