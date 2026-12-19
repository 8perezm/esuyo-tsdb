#!/usr/bin/env python3
"""R11 security: try to make enforcement_possible() skip checks while a
restricted role exists (catalog churn, concurrency, replica lag, SET ROLE,
bootstrap with 0 roles, restart with roles on disk).  Any query that reads
t10.secret while the only grant is SELECT(id) is a BLOCKER.
"""
import json, os, subprocess, threading, time
import psycopg

ES = 22352           # main SCRAM target
LEADER = 22354       # gateway cluster leader (PG port)
REPL = 22360         # replica PG port (started here)
REPLREPL = 22363     # replica replication port
FRESH = 22361        # fresh no-roles server
PW = "Role10!Passw0rd1"
BOOT = "bootpw"
ROOT = os.path.expanduser("~/bench/wt-review-roles10-srv")
BIN = ROOT + "/target/debug/esuyo-server"
RUN = ROOT + "/run11"
OUT = os.environ.get("OUT", RUN)
RES = []


def con(port, user="esuyo", pw=BOOT, db="esuyo", timeout=5):
    d = f"host=127.0.0.1 port={port} user={user} dbname={db} connect_timeout={timeout}"
    if pw:
        d += f" password={pw}"
    return psycopg.connect(d, autocommit=True)


def q(c, sql):
    try:
        cur = c.cursor(); cur.execute(sql)
        rows = [tuple(str(x) for x in r) for r in cur.fetchall()] if cur.description else None
        return ("ok", cur.statusmessage or "", rows)
    except psycopg.Error as e:
        return ("err", e.sqlstate or "?????", str(e).splitlines()[0][:140])


def add(group, label, verdict, detail, n=1):
    RES.append(dict(group=group, label=label, verdict=verdict, n=n, detail=str(detail)[:1200]))
    print(f"{verdict:8} {group}/{label} N={n} :: {str(detail)[:200]}", flush=True)


def blocked(c, label, group):
    r = q(c, "SELECT secret FROM t10")
    ok_id = q(c, "SELECT id FROM t10")
    add(group, label, "PASS" if r[0] == "err" and ok_id[0] == "ok" else "BLOCKER",
        dict(secret=r[0:2], id=ok_id[0:2]))


def wait_port(port, secs=15):
    end = time.time() + secs
    while time.time() < end:
        try:
            con(port, timeout=1).close(); return True
        except Exception:
            time.sleep(0.2)
    return False


def start_extra():
    pwf = RUN + "/sec_pw"; open(pwf, "w").write(BOOT + "\n")
    secret = RUN + "/cluster_secret"
    procs = []
    if not wait_port(REPL):
        p = subprocess.Popen(["timeout", "600", BIN, "--data-dir", RUN + "/sec_replica",
                              "--listen", "127.0.0.1:%d" % REPL, "--auth", "scram",
                              "--user", "esuyo", "--password-file", pwf,
                              "--role", "replica", "--follow", "127.0.0.1:22362",
                              "--repl-listen", "127.0.0.1:%d" % REPLREPL,
                              "--cluster-secret-file", secret],
                             stdout=open(RUN + "/sec_replica.log", "ab"),
                             stderr=subprocess.STDOUT)
        procs.append(p); wait_port(REPL)
    if not wait_port(FRESH):
        p = subprocess.Popen(["timeout", "600", BIN, "--data-dir", RUN + "/sec_fresh",
                              "--listen", "127.0.0.1:%d" % FRESH, "--auth", "scram",
                              "--user", "esuyo", "--password-file", pwf,
                              "--repl-listen", "off"],
                             stdout=open(RUN + "/sec_fresh.log", "ab"),
                             stderr=subprocess.STDOUT)
        procs.append(p); wait_port(FRESH)
    return procs


def main():
    procs = start_extra()
    admin = con(ES)
    # restricted role with SELECT(id) only
    q(admin, "DROP ROLE IF EXISTS sec11")
    q(admin, "CREATE ROLE sec11 LOGIN PASSWORD '%s'" % PW)
    q(admin, "GRANT SELECT(id) ON t10 TO sec11")
    ro = con(ES, "sec11", PW)
    blocked(ro, "baseline_secret", "baseline")

    # --- A: create/drop roles repeatedly while restricted reads ---
    stop = threading.Event()
    churn = {"n": 0}
    def churner():
        i = 0
        while not stop.is_set():
            name = "churn11_%d" % (i % 5)
            q(admin, "CREATE ROLE %s LOGIN PASSWORD '%s'" % (name, PW))
            q(admin, "DROP ROLE %s" % name)
            churn["n"] += 1; i += 1
    t = threading.Thread(target=churner, daemon=True); t.start()
    bad = 0; n = 0
    for _ in range(120):
        n += 1
        if q(ro, "SELECT secret FROM t10")[0] == "ok": bad += 1
    stop.set(); t.join(timeout=5)
    add("churn", "create_drop_while_reading", "PASS" if bad == 0 else "BLOCKER",
        dict(attempts=n, secret_reads=bad, catalog_mutations=churn["n"]), n)

    # --- B: churn while an explicit-transaction read is staged ---
    bad = 0; n = 0
    stop.clear(); t = threading.Thread(target=churner, daemon=True); t.start()
    for i in range(80):
        n += 1
        q(ro, "BEGIN")
        if q(ro, "SELECT secret FROM t10")[0] == "ok": bad += 1
        q(ro, "ROLLBACK")
    stop.set(); t.join(timeout=5)
    add("churn", "tx_read_while_creating", "PASS" if bad == 0 else "BLOCKER",
        dict(attempts=n, secret_reads=bad, catalog_mutations=churn["n"]), n)

    # --- C: statement started before a role exists, reads after CREATE ROLE ---
    fresh = con(FRESH)
    q(fresh, "DROP TABLE IF EXISTS t10")
    q(fresh, "CREATE TABLE t10(id int primary key, secret text)")
    q(fresh, "INSERT INTO t10 VALUES (1,'alpha')")
    cur = fresh.cursor()
    cur.execute("SELECT count(*) FROM t10")  # starts before role creation
    q(fresh, "CREATE ROLE late11 LOGIN PASSWORD '%s'" % PW)
    q(fresh, "GRANT SELECT(id) ON t10 TO late11")
    cur.fetchall(); cur.close()
    late = con(FRESH, "late11", PW)
    blocked(late, "role_created_midflight", "late_catalog")
    late.close(); fresh.close()

    # --- D: replica whose catalog arrives later ---
    lead = con(LEADER)
    q(lead, "DROP ROLE IF EXISTS repl11")
    q(lead, "CREATE ROLE repl11 LOGIN PASSWORD '%s'" % PW)
    q(lead, "GRANT SELECT(id) ON t10 TO repl11")
    seen = 0
    for _ in range(60):
        try:
            r = con(REPL, "repl11", PW, timeout=1)
            seen = 1; break
        except Exception:
            time.sleep(0.25)
    if seen:
        bad = 0; n = 0
        for _ in range(60):
            n += 1
            if q(r, "SELECT secret FROM t10")[0] == "ok": bad += 1
        add("replica", "late_catalog_enforced", "PASS" if bad == 0 else "BLOCKER",
            dict(attempts=n, secret_reads=bad), n)
        r.close()
    else:
        add("replica", "late_catalog_enforced", "UNTESTED", "replica never accepted role login")

    # --- E: SET ROLE with an empty catalog, then a role appears ---
    q(admin, "DROP ROLE sec11")  # catalog still has other roles; use FRESH below
    f2 = con(FRESH)
    setr = q(f2, "SET ROLE nosuch11")
    setb = q(f2, "SET ROLE esuyo")
    rst = q(f2, "RESET ROLE")
    add("set_role", "empty_catalog", "PASS" if setr[0] == "err" and setb[0] == "ok" and rst[0] == "ok"
        else "BLOCKER", dict(nosuch=setr[0:2], bootstrap=setb[0:2], reset=rst[0:2]))
    q(f2, "CREATE ROLE mr11 LOGIN PASSWORD '%s'" % PW)
    q(f2, "GRANT SELECT(id) ON t10 TO mr11")
    mr = con(FRESH, "mr11", PW)
    blocked(mr, "after_first_role", "set_role")
    mr.close(); f2.close()

    # --- F: bootstrap with roles dropped to zero, then a role reappears ---
    for r in ("cr10", "plain10", "ro10", "su2", "gwro", "dml10", "sec11", "repl11", "late11", "mr11"):
        q(admin, "DROP ROLE IF EXISTS " + r)
    nroles = q(admin, "SELECT count(*) FROM pg_roles")
    boot = q(admin, "SELECT secret FROM t10")
    add("zero_roles", "bootstrap_after_drop_all", "PASS" if boot[0] == "ok" else "BLOCKER",
        dict(roles=nroles[2], bootstrap_secret=boot[0:2]))
    q(admin, "CREATE ROLE zero11 LOGIN PASSWORD '%s'" % PW)
    q(admin, "GRANT SELECT(id) ON t10 TO zero11")
    zr = con(ES, "zero11", PW)
    blocked(zr, "after_zero_to_one", "zero_roles")
    # negative control: a role really granted SELECT(secret) MUST be readable
    q(admin, "CREATE ROLE neg11 LOGIN PASSWORD '%s'" % PW)
    q(admin, "GRANT SELECT ON t10 TO neg11")
    ng = con(ES, "neg11", PW)
    nr = q(ng, "SELECT secret FROM t10")
    add("negctl", "granted_secret_readable", "PASS" if nr[0] == "ok" else "BLOCKER",
        dict(result=nr[0:2]), 1)
    ng.close(); zr.close()

    # --- G: restart with roles on disk ---
    admin.close()
    # restart the SCRAM server by its recorded PID
    pid = int(open(RUN + "/es_scram.pid").read().strip())
    os.kill(pid, 15)
    for _ in range(40):
        try: os.kill(pid, 0)
        except OSError: break
        time.sleep(0.2)
    time.sleep(1)
    p = subprocess.Popen(["timeout", "5400", BIN, "--data-dir", RUN + "/es_scram",
                          "--listen", "127.0.0.1:%d" % ES, "--auth", "scram",
                          "--user", "esuyo", "--password-file", RUN + "/es_pw",
                          "--repl-listen", "off"],
                         stdout=open(RUN + "/es_scram2.log", "ab"), stderr=subprocess.STDOUT)
    open(RUN + "/es_scram.pid", "w").write(str(p.pid) + "\n")
    wait_port(ES)
    rr = con(ES, "zero11", PW)
    blocked(rr, "after_restart", "restart")
    rr.close()

    for p in procs:
        if p and p.poll() is None:
            p.terminate()
            try: p.wait(timeout=5)
            except Exception: p.kill()
    with open(os.path.join(OUT, "sec_11.json"), "w") as f:
        json.dump(RES, f, indent=1)
    from collections import Counter
    print("SUMMARY", dict(Counter(r["verdict"] for r in RES)), "N=", len(RES), flush=True)


if __name__ == "__main__":
    main()
