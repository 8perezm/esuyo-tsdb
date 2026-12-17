"""Shared helpers for the roles adversarial differential review.

Two targets:
  * PG  : private PostgreSQL 18 on 127.0.0.1:19800 (trust), superuser 'miguel'
  * ESU : esuyo-server under test on 127.0.0.1:19810 (scram), bootstrap 'esuyo'
          with password 'bootpw'; catalog roles have LOGIN PASSWORD 'pw'.

Every probe runs identical setup + statement on both and compares the
outcome: allowed/denied and SQLSTATE class. Differences are classified as
  SECURITY  = we allow what PG denies
  AVAIL     = we deny what PG allows
  MSG       = both agree on allow/deny but differ in SQLSTATE/message
"""
from __future__ import annotations
import json, sys, time
import psycopg
from psycopg import sql as psql

PG_DSN = "host=127.0.0.1 port=19800 user=miguel dbname=postgres"
ES_DSN = "host=127.0.0.1 port=19810 user={user} password={pw} dbname=esuyo"

CLASS_ORDER = {"SECURITY": 0, "AVAIL": 1, "MSG": 2, "OK": 3}
DUMMY = "__none__"


def pgconn(user="miguel", pw=None):
    c = psycopg.connect(f"host=127.0.0.1 port=19800 user={user} dbname=postgres "
                        "options='-c search_path=public'",
                        autocommit=True, connect_timeout=5)
    return c


def esconn(user="esuyo", pw="bootpw"):
    return psycopg.connect(ES_DSN.format(user=user, pw=pw), autocommit=True, connect_timeout=5)


def outcome(fn):
    """Run fn(); return ('ok', tag/rows-marker) or ('err', sqlstate, msg)."""
    try:
        r = fn()
        if r is None:
            return ("ok", "")
        if isinstance(r, (list, tuple)):
            return ("ok", f"rows:{len(r)}")
        tag = getattr(r, "rowcount", None)
        return ("ok", str(getattr(r, "statusmessage", "") or tag or ""))
    except psycopg.Error as e:
        code = e.sqlstate or "?????"
        msg = str(e).split("\n")[0][:200]
        return ("err", code, msg)
    except Exception as e:  # transport or driver-level failure
        return ("err", "XXXX", type(e).__name__ + ": " + str(e)[:160])


def cls(out):
    """SQLSTATE class (first two digits), or 'ok'."""
    return out[0] if out[0] == "ok" else (out[1][:2] if len(out[1]) >= 2 else out[1])


def classify(pg, es):
    """Return (severity, note) comparing PG vs esuyo outcomes."""
    pallow = pg[0] == "ok"
    eallow = es[0] == "ok"
    if pallow == eallow:
        if pallow:
            return ("OK", "")
        # both denied: same class?
        pc = cls(pg); ec = cls(es)
        if pc == ec:
            return ("OK", "")
        # 42501 vs other class is the important one
        if pc == "42" and ec != "42":
            return ("MSG", f"PG {pg[1]} vs ES {es[1]}")
        return ("MSG", f"PG {pg[1]} vs ES {es[1]}")
    if eallow and not pallow:
        return ("SECURITY", f"ES allowed, PG denied ({pg[1]})")
    return ("AVAIL", f"ES denied ({es[1]}), PG allowed")


def show(label, pg, es, sev, note):
    print(f"[{sev:8}] {label}")
    print(f"           PG : {pg}")
    print(f"           ES : {es}")
    if note:
        print(f"           {note}")


class Result:
    def __init__(self):
        self.rows = []

    def add(self, group, label, pg, es):
        sev, note = classify(pg, es)
        self.rows.append(dict(group=group, label=label, pg=list(pg), es=list(es),
                              severity=sev, note=note))
        return sev

    def summary(self):
        from collections import Counter
        return dict(Counter(r["severity"] for r in self.rows))

    def save(self, path):
        with open(path, "w", encoding="utf-8") as f:
            json.dump(self.rows, f, indent=1, default=str)

    def defects(self):
        return [r for r in self.rows if r["severity"] in ("SECURITY", "AVAIL")]


def fresh_world_pg():
    """Create a fresh, identical privilege world in PG. Returns superuser conn."""
    c = pgconn()
    c.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
    c.execute("SET search_path TO public;")
    c.execute("GRANT ALL ON SCHEMA public TO PUBLIC;")
    roles = ["own_r", "mem_r", "noinh_r", "plain_r", "super_r", "mgr_r", "renamed_r", "evil"]
    for m in roles:
        for r in roles:
            try:
                c.execute(f"REVOKE {r} FROM {m};")
            except Exception:
                pass
    for r in roles:
        try:
            c.execute(f'DROP ROLE IF EXISTS {r};')
        except Exception:
            pass
    for r, opts in [
        ("own_r", "LOGIN PASSWORD 'pw'"),
        ("mem_r", "LOGIN PASSWORD 'pw'"),
        ("noinh_r", "LOGIN NOINHERIT PASSWORD 'pw'"),
        ("plain_r", "LOGIN PASSWORD 'pw'"),
        ("super_r", "LOGIN SUPERUSER PASSWORD 'pw'"),
        ("mgr_r", "LOGIN CREATEROLE PASSWORD 'pw'"),
    ]:
        c.execute(f"CREATE ROLE {r} {opts};")
    # objects owned by own_r
    c.execute("SET ROLE own_r;")
    c.execute("CREATE TABLE t (a int, b text, c double precision);")
    c.execute("INSERT INTO t VALUES (1,'x',1.5),(2,'y',2.5);")
    c.execute("CREATE VIEW v AS SELECT a,b FROM t;")
    c.execute("CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql AS $$ SELECT x+1 $$;")
    c.execute("CREATE SEQUENCE s;")
    c.execute("CREATE INDEX ix ON t(a);")
    c.execute("RESET ROLE;")
    return c


def fresh_world_es():
    """Create the same world in esuyo via the bootstrap superuser."""
    c = esconn()
    # Enumerate and drop all user objects from the previous run.
    try:
        for (name,) in c.execute("SELECT tablename FROM pg_tables").fetchall():
            try: c.execute(f'DROP TABLE IF EXISTS "{name}"')
            except Exception: pass
    except Exception: pass
    try:
        for (name,) in c.execute("SELECT viewname FROM pg_views").fetchall():
            try: c.execute(f'DROP VIEW IF EXISTS "{name}"')
            except Exception: pass
    except Exception: pass
    # pg_views always returns no rows in this engine; drop known view names.
    for name in ["v", "v1", "v2", "v3"]:
        try: c.execute(f'DROP VIEW IF EXISTS "{name}"')
        except Exception: pass
    # Drop user-defined functions (user oids are large; builtins are small).
    try:
        for (name, oid) in c.execute("SELECT proname, oid FROM pg_proc").fetchall():
            if oid >= 600000 or name == "f":
                try: c.execute(f'DROP FUNCTION IF EXISTS "{name}"')
                except Exception: pass
    except Exception: pass
    # Drop roles except the bootstrap virtual/superuser 'esuyo'.
    try:
        roles = [r for (r,) in c.execute("SELECT rolname FROM pg_roles").fetchall()
                 if r not in ("esuyo", "miguel")]
    except Exception:
        roles = []
    for r in roles:
        try: c.execute(f'DROP ROLE IF EXISTS "{r}"')
        except Exception: pass
    for r, opts in [
        ("own_r", "LOGIN PASSWORD 'pw'"),
        ("mem_r", "LOGIN PASSWORD 'pw'"),
        ("noinh_r", "LOGIN NOINHERIT PASSWORD 'pw'"),
        ("plain_r", "LOGIN PASSWORD 'pw'"),
        ("super_r", "LOGIN SUPERUSER PASSWORD 'pw'"),
        ("mgr_r", "LOGIN CREATEROLE PASSWORD 'pw'"),
    ]:
        c.execute(f"CREATE ROLE {r} {opts}")
    # connect as own_r to create owned objects
    o = esconn("own_r", "pw")
    o.execute("CREATE TABLE t (a LONG, b SYMBOL, c DOUBLE)")
    o.execute("INSERT INTO t VALUES (1, 'x', 1.5), (2, 'y', 2.5)")
    o.execute("CREATE VIEW v AS SELECT a, b FROM t")
    o.execute("CREATE FUNCTION f(x LONG) RETURNS LONG AS $$ SELECT x + 1 $$")
    return c
