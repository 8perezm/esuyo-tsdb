"""Round-8 independent review harness helpers.
PG 18.7 oracle 127.0.0.1:22010 (miguel/trust), ES SCRAM 22011 (esuyo/bootpw),
ES trust 22012.  All probes use socket timeouts so nothing hangs the run."""
import json, os, time, socket
import psycopg

PGPORT = 22351
ESPORT = 22352
ESTRUST = 22353

def _dsn(port, user, pw=None, db="esuyo", **kw):
    s = f"host=127.0.0.1 port={port} user={user} dbname={db} connect_timeout=4"
    if pw is not None:
        s += f" password={pw}"
    for k, v in kw.items():
        s += f" {k}={v}"
    return s

def pgconn(user="miguel", pw="PgMiguel!Passw0rd1", **kw):
    return psycopg.connect(_dsn(PGPORT, user, pw, "postgres", **kw), autocommit=True)

def esconn(user="esuyo", pw="bootpw", **kw):
    return psycopg.connect(_dsn(ESPORT, user, pw, "esuyo", **kw), autocommit=True)

def estrust(user="esuyo", **kw):
    return psycopg.connect(_dsn(ESTRUST, user, None, "esuyo", **kw), autocommit=True)

def run(c, sql, params=None):
    try:
        cur = c.cursor()
        cur.execute(sql, params)
        if cur.description:
            rows = cur.fetchall()
            return ("ok", [tuple(str(x) for x in r) for r in rows[:50]])
        return ("ok", cur.statusmessage or "")
    except psycopg.Error as e:
        return ("err", e.sqlstate or "?????", str(e).split("\n")[0][:200])
    except Exception as e:
        return ("err", "XXXX", type(e).__name__ + ": " + str(e)[:180])

def classify(pg, es):
    pa, ea = pg[0] == "ok", es[0] == "ok"
    if pa == ea:
        return "OK"
    return "SECURITY" if ea else "AVAIL"

class Res:
    def __init__(self):
        self.rows = []
    def add(self, group, label, pg, es, note=""):
        sev = classify(pg, es)
        self.rows.append(dict(group=group, label=label, pg=pg, es=es,
                              severity=sev, note=note[:300]))
        if sev != "OK":
            print(f"{sev:8} {group}/{label} PG={pg[0]} ES={es[0]} :: {note[:100]}", flush=True)
        return sev
    def fact(self, group, label, es, expected, note=""):
        sev = "OK" if es[0] == expected else "SECURITY"
        self.rows.append(dict(group=group, label=label, pg=[], es=es,
                              severity=sev, note=note[:300]))
        if sev != "OK":
            print(f"{sev:8}(fact) {group}/{label} ES={es} exp={expected} :: {note[:100]}", flush=True)
        return sev
    def info(self, group, label, detail):
        self.rows.append(dict(group=group, label=label, pg=[], es=[],
                              severity="INFO", note=str(detail)[:500]))
        print(f"INFO     {group}/{label} :: {str(detail)[:120]}", flush=True)
    def save(self, path):
        from collections import Counter
        with open(path, "w") as f:
            json.dump(self.rows, f, indent=1, default=str)
        print("summary", dict(Counter(r["severity"] for r in self.rows)),
              "total", len(self.rows), flush=True)
