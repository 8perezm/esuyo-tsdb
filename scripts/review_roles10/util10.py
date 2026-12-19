"""Round-10 independent review harness helpers.

Oracle:  PostgreSQL 18.7 (fresh --locale=C data dir, scram-first pg_hba)
Targets: ES branch release binary (SCRAM + trust), gateway leader/gateway.
All connections use connect_timeout so nothing hangs the run.
"""
import json
import sys
from collections import Counter

import psycopg

# ports (task: 22250..22299)
PGPORT = int(__import__("os").environ.get("R10_PGPORT", "22251"))
ESPORT = int(__import__("os").environ.get("R10_ESPORT", "22252"))
ESTRUST = int(__import__("os").environ.get("R10_ESTRUST", "22253"))
GWLEAD = int(__import__("os").environ.get("R10_GWLEAD", "22254"))
GWPORT = int(__import__("os").environ.get("R10_GWPORT", "22255"))

BOOTPW = "bootpw"


def _dsn(port, user, pw=None, db="esuyo", **kw):
    s = f"host=127.0.0.1 port={port} user={user} dbname={db} connect_timeout=4"
    if pw is not None:
        s += f" password={pw}"
    for k, v in kw.items():
        s += f" {k}={v}"
    return s


def pgconn(user="miguel", pw="PgMiguel!Passw0rd1", db="postgres", **kw):
    return psycopg.connect(_dsn(PGPORT, user, pw, db, **kw), autocommit=True)


def esconn(user="esuyo", pw=BOOTPW, **kw):
    return psycopg.connect(_dsn(ESPORT, user, pw, "esuyo", **kw), autocommit=True)


def estrust(user="esuyo", **kw):
    return psycopg.connect(_dsn(ESTRUST, user, None, "esuyo", **kw), autocommit=True)


def gwconn(user="esuyo", pw=BOOTPW, **kw):
    return psycopg.connect(_dsn(GWPORT, user, pw, "esuyo", **kw), autocommit=True)


def run(cur, sql, params=None):
    """Execute one statement, returning (state, detail)."""
    try:
        c = cur.cursor() if hasattr(cur, "cursor") else cur
        c.execute(sql, params)
        if c.description:
            rows = c.fetchall()
            return ("ok", [tuple(str(x) for x in r) for r in rows[:50]])
        return ("ok", c.statusmessage or "")
    except psycopg.Error as e:
        return ("err", (e.sqlstate or "?????"), str(e).split("\n")[0][:180])
    except Exception as e:
        return ("err", "XXXX", type(e).__name__ + ": " + str(e)[:180])


def q(conn, sql, params=None):
    return run(conn, sql, params)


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
                              severity=sev, note=str(note)[:400]))
        if sev != "OK":
            print(f"{sev:8} {group}/{label} PG={pg} ES={es} :: {str(note)[:120]}",
                  flush=True)
        return sev

    def fact(self, group, label, es, expected, note=""):
        sev = "OK" if es[0] == expected else "SECURITY"
        self.rows.append(dict(group=group, label=label, pg=[], es=es,
                              severity=sev, note=str(note)[:400]))
        if sev != "OK":
            print(f"{sev:8}(fact) {group}/{label} ES={es} exp={expected} :: {str(note)[:120]}",
                  flush=True)
        return sev

    def info(self, group, label, detail):
        self.rows.append(dict(group=group, label=label, pg=[], es=[],
                              severity="INFO", note=str(detail)[:800]))
        print(f"INFO     {group}/{label} :: {str(detail)[:160]}", flush=True)

    def save(self, path):
        with open(path, "w") as f:
            json.dump(self.rows, f, indent=1, default=str)
        print("summary", dict(Counter(r["severity"] for r in self.rows)),
              "total", len(self.rows), flush=True)
        return dict(Counter(r["severity"] for r in self.rows))
