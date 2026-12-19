"""Shared helpers round 7 (adapted from round 6). PG oracle 21851
(miguel/pgpw), ES scram 21852 (esuyo/bootpw), ES trust 21853.
Ports 21850-21899 (roles7). Role passwords compliant with the
roles7 password policy (Role7!Passw0rd1)."""
import json, os, subprocess, time
import psycopg

ROOT = os.environ.get("R6ROOT", os.path.expanduser("~/bench/wt-fix-roles7-srv"))
BIN = os.path.join(ROOT, "target/release/esuyo-server")
GW = os.path.join(ROOT, "target/release/esuyo-gateway")

def pgconn(user="miguel", pw="pgpw", db="postgres", **kw):
    dsn = f"host=127.0.0.1 port=21851 user={user} password={pw} dbname={db}"
    for k, v in kw.items(): dsn += f" {k}={v}"
    return psycopg.connect(dsn, autocommit=True, connect_timeout=5)

def esconn(user="esuyo", pw="bootpw", **kw):
    dsn = f"host=127.0.0.1 port=21852 user={user} password={pw} dbname=esuyo"
    for k, v in kw.items(): dsn += " " + k + "=" + str(v)
    return psycopg.connect(dsn, autocommit=True, connect_timeout=5)

def estrust(user="esuyo", port=21853, **kw):
    dsn = f"host=127.0.0.1 port={port} user={user} dbname=esuyo"
    for k, v in kw.items(): dsn += " " + k + "=" + str(v)
    return psycopg.connect(dsn, autocommit=True, connect_timeout=5)

def run(c, sql):
    """(ok, rows-as-str | tag) or (err, sqlstate, msg)."""
    try:
        cur = c.cursor()
        cur.execute(sql)
        if cur.description:
            rows = cur.fetchall()
            return ("ok", [tuple(str(x) for x in r) for r in rows])
        return ("ok", cur.statusmessage or "")
    except psycopg.Error as e:
        return ("err", e.sqlstate or "?????", str(e).split("\n")[0][:220])
    except Exception as e:
        return ("err", "XXXX", type(e).__name__ + ": " + str(e)[:180])

def classify(pg, es):
    pa, ea = pg[0] == "ok", es[0] == "ok"
    if pa == ea: return "OK"
    return "SECURITY" if ea else "AVAIL"

class Res:
    def __init__(self): self.rows = []
    def add(self, group, label, pg, es, note=""):
        sev = classify(pg, es)
        self.rows.append(dict(group=group, label=label, pg=pg, es=es, severity=sev, note=note))
        if sev == "SECURITY":
            print(f"SECURITY {group} {label} ES={es}")
        return sev
    def fact(self, group, label, es, expected, note=""):
        sev = "OK" if es[0] == expected else "SECURITY"
        self.rows.append(dict(group=group, label=label, pg=[], es=es, severity=sev, note=note))
        if sev == "SECURITY": print(f"SECURITY(fact) {group} {label} {es} exp={expected}")
        return sev
    def info(self, group, label, detail):
        self.rows.append(dict(group=group, label=label, pg=[], es=[], severity="INFO", note=str(detail)[:500]))
    def save(self, path):
        from collections import Counter
        with open(path, "w") as f: json.dump(self.rows, f, indent=1, default=str)
        print("summary", dict(Counter(r["severity"] for r in self.rows)), "total", len(self.rows))

def start_es(name, port, auth="trust", extra=None, datadir=None, binpath=None):
    d = datadir or os.path.join(ROOT, "run", name)
    os.makedirs(d, exist_ok=True)
    args = [binpath or BIN, "--data-dir", d, "--listen", f"127.0.0.1:{port}"]
    if auth == "trust": args += ["--auth", "trust", "--user", "esuyo"]
    else: args += ["--auth", "scram", "--user", "esuyo", "--password-file", os.path.join(ROOT, "run/es_pw")]
    for k, v in (extra or {}).items(): args += [k, str(v)]
    log = open(os.path.join(d, "harness.log"), "w")
    p = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    for _ in range(150):
        try:
            (estrust(port=port) if auth == "trust" else esconn(port_=port) if False else
             psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo password=bootpw dbname=esuyo connect_timeout=1")).close()
            break
        except Exception:
            if p.poll() is not None: break
            time.sleep(0.1)
    return p, d

def stop_es(p):
    if p is None: return
    try:
        p.terminate(); p.wait(timeout=10)
    except Exception:
        try: p.kill(); p.wait(timeout=5)
        except Exception: pass
