#!/usr/bin/env python3
"""Task 4: restart with a CHANGED configured password.

Which wins: the verifier recorded at start (config) or the stored catalog
verifier?  PG semantics: once a role password is stored it wins; the
password file is irrelevant.  Also covers the pure-virtual (no catalog
row) and materialised-but-no-password-change cases.
"""
import os, signal, subprocess, time
import psycopg
from util10 import q, Res

ROOT = os.path.expanduser("~/bench/wt-review-roles9-srv")
BIN = ROOT + "/target/release/esuyo-server"
RUN = ROOT + "/run10"
PORT = 22258
OUT = os.environ.get("OUT", RUN)


def start(datadir, pwfile):
    pw = open(RUN + "/es_pw", "w"); pw.write(pwfile + "\n"); pw.close()
    args = [BIN, "--data-dir", RUN + "/" + datadir, "--listen", f"127.0.0.1:{PORT}",
            "--auth", "scram", "--user", "esuyo", "--password-file", RUN + "/es_pw",
            "--repl-listen", "off"]
    log = open(RUN + "/" + datadir + ".restart.log", "w")
    p = subprocess.Popen(["timeout", "300"] + args, stdout=log, stderr=subprocess.STDOUT)
    for _ in range(40):
        try:
            c = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo "
                                f"connect_timeout=1", autocommit=True)
            c.close()
            return p
        except Exception:
            if p.poll() is not None:
                break
            time.sleep(0.3)
    return p


def stop(p):
    if p and p.poll() is None:
        os.kill(p.pid, signal.SIGTERM)
        for _ in range(30):
            if p.poll() is not None:
                break
            time.sleep(0.1)
        if p.poll() is None:
            os.kill(p.pid, signal.SIGKILL)
            p.wait()


def login(pw):
    try:
        c = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo "
                            f"password={pw} connect_timeout=4", autocommit=True)
        ok = q(c, "SELECT 1")[0] == "ok"
        c.close()
        return "ok" if ok else "err"
    except Exception:
        return "err"


def admin(sql, pw="bootpw"):
    c = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo "
                        f"password={pw} connect_timeout=4", autocommit=True)
    r = q(c, sql); c.close(); return r


def main():
    res = Res()
    # --- case A: stored password changed, restart with a different config ---
    subprocess.run(["fuser", "-k", f"{PORT}/tcp"], stdout=subprocess.DEVNULL,
                   stderr=subprocess.DEVNULL)
    import shutil
    shutil.rmtree(RUN + "/es_restartA", ignore_errors=True)
    p = start("es_restartA", "bootpw")
    res.fact("restart", "A_before_bootpw", (login("bootpw"), ""), "ok")
    r = admin("ALTER ROLE esuyo PASSWORD 'StoredNew!Passw0rd1'")
    res.info("restart", "A_alter", r)
    res.fact("restart", "A_stored_login", (login("StoredNew!Passw0rd1"), ""), "ok")
    res.fact("restart", "A_old_config_fails", (login("bootpw"), ""), "err")
    stop(p); time.sleep(0.5)
    p = start("es_restartA", "newbootpw")
    a_stored = login("StoredNew!Passw0rd1")
    a_config = login("newbootpw")
    res.fact("restart", "A_after_restart_stored", (a_stored, ""), "ok",
             "PG: stored role password wins after restart")
    res.fact("restart", "A_after_restart_config", (a_config, ""), "err",
             "PG: new password file does NOT override stored role password")
    stop(p); time.sleep(0.5)

    # --- case B: materialised by CONNECTION LIMIT but no PASSWORD change ---
    shutil.rmtree(RUN + "/es_restartB", ignore_errors=True)
    p = start("es_restartB", "bootpw")
    r = admin("ALTER ROLE esuyo CONNECTION LIMIT 7")
    res.info("restart", "B_alter", r)
    res.fact("restart", "B_before", (login("bootpw"), ""), "ok")
    stop(p); time.sleep(0.5)
    p = start("es_restartB", "newbootpw")
    b_boot = login("bootpw")
    b_config = login("newbootpw")
    res.info("restart", "B_after", {"bootpw": b_boot, "newbootpw": b_config,
                                    "note": "materialised row carried bootpw verifier (R9-1)"})
    stop(p); time.sleep(0.5)

    # --- case C: pure virtual (no DDL), restart with new config ---
    shutil.rmtree(RUN + "/es_restartC", ignore_errors=True)
    p = start("es_restartC", "bootpw")
    res.fact("restart", "C_before", (login("bootpw"), ""), "ok")
    stop(p); time.sleep(0.5)
    p = start("es_restartC", "newbootpw")
    c_old = login("bootpw")
    c_new = login("newbootpw")
    res.fact("restart", "C_after_old_config_fails", (c_old, ""), "err")
    res.fact("restart", "C_after_new_config", (c_new, ""), "ok",
             "no catalog row: config password fallback still wins on restart")
    stop(p)

    res.save(os.path.join(OUT, "restart10.json"))

if __name__ == "__main__":
    main()
