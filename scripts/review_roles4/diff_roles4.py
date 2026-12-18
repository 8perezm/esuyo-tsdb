#!/usr/bin/env python3
"""Independent re-review differential harness for roles/privileges (roles2).

Compares esuyo-server (feat/roles + fixes) against a real PostgreSQL 18
oracle on the same privilege world. Classification per probe:

  SECURITY = esuyo allows, PG denies           (highest priority)
  AVAIL    = esuyo denies, PG allows
  MSG      = both deny but SQLSTATE class differs
  DATA     = both allow but returned rows differ
  OK       = same outcome

Every case builds its own uniquely-suffixed world, so no resets needed.

Run on the Linux server:
  PYTHONPATH=$HOME/bench/pyclient python3 diff_roles2.py [--only substr]
"""
from __future__ import annotations
import json
import sys
import time
import traceback

import psycopg

PG_DSN = dict(host="127.0.0.1", port=19900, user="miguel", dbname="postgres")
ES_DSN = dict(host="127.0.0.1", port=19910, user="esuyo", password="bootpw", dbname="esuyo")

DIALECT = {
    "pg": dict(INT="int", TEXT="text", FLOAT="double precision", BOOL="boolean",
               BIG="bigint"),
    "es": dict(INT="LONG", TEXT="SYMBOL", FLOAT="DOUBLE", BOOL="BOOL", BIG="LONG"),
}


class Node:
    def __init__(self, name, dsn, superuser):
        self.name = name
        self.dsn = dsn
        self.superuser = superuser
        self.conns = {}

    def _connect(self, user, password):
        d = dict(self.dsn)
        d["user"] = user
        # Round 4: the PG oracle uses scram on host, so the superuser needs
        # its password too (the roles2 harness assumed trust/peer).
        if self.name == "pg" and password is None:
            password = "pgpw"
        if password is not None:
            d["password"] = password
        return psycopg.connect(**d, autocommit=True, connect_timeout=5)

    def conn(self, session, user, password=None):
        key = (session, user)
        if key not in self.conns:
            self.conns[key] = self._connect(user, password)
        return self.conns[key]

    def q(self, sql, actor=None, session=None, password="pw"):
        user = self.superuser if actor in (None, "@super") else actor
        pw = None if actor in (None, "@super") else password
        session = session or ("s:" + user)
        try:
            c = self.conn(session, user, pw)
            cur = c.execute(sql)
            rows = cur.fetchall() if cur.description else []
            return ("ok", [tuple(map(str, r)) for r in rows], cur.statusmessage or "")
        except psycopg.Error as e:
            return ("err", e.sqlstate or "?????", str(e).strip().split("\n")[0][:180])
        except Exception as e:  # connection-level failure
            return ("err", "XXXX", type(e).__name__ + ": " + str(e)[:160])

    def q_copy(self, sql, actor=None, session=None, password="pw", data=None):
        user = self.superuser if actor in (None, "@super") else actor
        pw = None if actor in (None, "@super") else password
        session = session or ("c:" + user)
        try:
            c = self.conn(session, user, pw)
            with c.cursor() as cur:
                with cur.copy(sql) as cp:
                    if data is not None:
                        cp.write(data)
                        return ("ok", [], "COPY")
                    buf = b""
                    for chunk in cp:
                        buf += chunk
            return ("ok", [buf.decode("utf-8", "replace")], "COPY")
        except psycopg.Error as e:
            return ("err", e.sqlstate or "?????", str(e).strip().split("\n")[0][:180])
        except Exception as e:
            return ("err", "XXXX", type(e).__name__ + ": " + str(e)[:160])

    def close_all(self):
        for c in self.conns.values():
            try:
                c.close()
            except Exception:
                pass
        self.conns.clear()

    def drop_all_roles(self, prefix):
        # role cleanup at end of a run (best effort)
        c = self.conn("cleanup", self.superuser, None)
        try:
            names = [r[0] for r in c.execute(
                "SELECT rolname FROM pg_roles WHERE rolname LIKE %s",
                (prefix + "%",)).fetchall()]
        except Exception:
            return
        for n in names:
            for stmt in (f'REVOKE ALL ON ALL TABLES IN SCHEMA public FROM "{n}"',
                         f'DROP ROLE IF EXISTS "{n}"'):
                try:
                    c.execute(stmt)
                except Exception:
                    pass


def cls(out):
    if out[0] == "ok":
        return "ok"
    return out[1][:2] if len(out[1]) >= 2 else out[1]


def classify(pg, es):
    p, e = pg[0] == "ok", es[0] == "ok"
    if p and e:
        if pg[1] == es[1]:
            return "OK"
        return "DATA"
    if e and not p:
        return "SECURITY"
    if p and not e:
        return "AVAIL"
    pc, ec = cls(pg), cls(es)
    if pc == ec:
        return "OK"
    return "MSG"


class Ctx:
    def __init__(self, suffix, results):
        self.s = suffix
        self.results = results
        self.pg = Node("pg", PG_DSN, "miguel")
        self.es = Node("es", ES_DSN, "esuyo")
        # PG 15+ removed PUBLIC CREATE on schema public; the esuyo model has
        # no schema privileges at all, so level the oracle.
        self.pg.q("GRANT ALL ON SCHEMA public TO PUBLIC")

    def plain(self, sql_pg, sql_es=None):
        return sql_pg, (sql_es if sql_es is not None else sql_pg)

    def world(self, stmts):
        """stmts: list of (actor, sql or (pg_sql, es_sql))."""
        for actor, sql in stmts:
            if isinstance(sql, tuple):
                sp, se = sql
            else:
                sp = se = sql
            rp = self.pg.q(sp, actor)
            re_ = self.es.q(se, actor)
            if rp[0] != "ok" or re_[0] != "ok":
                self.results.append(dict(case=self.case, label="WORLD:" + sp[:70],
                                         severity="WORLDFAIL",
                                         pg=list(rp), es=list(re_)))
                print(f"  [WORLDFAIL] {sp[:90]}\n     PG={rp}\n     ES={re_}")

    def probe(self, label, actor, sql_pg, sql_es=None, session=None):
        se = sql_es if sql_es is not None else sql_pg
        rp = self.pg.q(sql_pg, actor, session=session and ("pg:" + session))
        re_ = self.es.q(se, actor, session=session and ("es:" + session))
        sev = classify(rp, re_)
        self.results.append(dict(case=self.case, label=label, severity=sev,
                                 pg=list(rp), es=list(re_)))
        mark = "!" if sev in ("SECURITY", "DATA") else ("~" if sev == "AVAIL" else " ")
        print(f"  {mark}[{sev:8}] {label}\n       PG={rp}\n       ES={re_}")
        return rp, re_

    def probe_copy(self, label, actor, sql_pg, sql_es=None, session=None, data=None):
        se = sql_es if sql_es is not None else sql_pg
        rp = self.pg.q_copy(sql_pg, actor, session=session and ("pg:" + session), data=data)
        re_ = self.es.q_copy(se, actor, session=session and ("es:" + session), data=data)
        sev = classify(rp, re_)
        self.results.append(dict(case=self.case, label=label, severity=sev,
                                 pg=list(rp), es=list(re_)))
        mark = "!" if sev in ("SECURITY", "DATA") else ("~" if sev == "AVAIL" else " ")
        print(f"  {mark}[{sev:8}] {label}\n       PG={rp}\n       ES={re_}")
        return rp, re_

    def ddl(self, suffix):
        return DIALECT["pg"], DIALECT["es"]

    def round(self):
        self.pg.close_all()
        self.es.close_all()


CASES = []


def case(fn):
    CASES.append(fn)
    return fn


def tdef(d, name="t"):
    return f"CREATE TABLE {name} (a {d['INT']}, b {d['TEXT']}, c {d['FLOAT']})"


# ---------------------------------------------------------------- COPY ----
@case
def copy_query_leak(ctx):
    s = ctx.s
    t, sd = f"t_{s}", f"secret_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5),(2,'y',2.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5),(2,'y',2.5)")),
    ])
    ctx.probe("plain SELECT t", f"plain_{s}", f"SELECT a FROM {t}")
    ctx.probe_copy("COPY (SELECT a FROM t) TO STDOUT", f"plain_{s}",
              f"COPY (SELECT a FROM {t}) TO STDOUT")
    ctx.probe_copy("COPY t TO STDOUT", f"plain_{s}", f"COPY {t} TO STDOUT")


@case
def copy_view(ctx):
    s = ctx.s
    t, v = f"t_{s}", f"v_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5)")),
        (f"own_{s}", (f"CREATE VIEW {v} AS SELECT a, b FROM {t}",
                      f"CREATE VIEW {v} AS SELECT a, b FROM {t}")),
        (f"own_{s}", f"GRANT SELECT ON {v} TO plain_{s}"),
    ])
    ctx.probe("plain SELECT v (has SELECT v only)", f"plain_{s}", f"SELECT * FROM {v}")
    ctx.probe("plain COPY v TO STDOUT", f"plain_{s}", f"COPY {v} TO STDOUT")
    ctx.probe("plain COPY (SELECT * FROM v) TO STDOUT", f"plain_{s}",
              f"COPY (SELECT * FROM {v}) TO STDOUT")


# --------------------------------------------------- DML subquery bypass ----
@case
def insert_values_subquery(ctx):
    s = ctx.s
    t, sd = f"t_{s}", f"secret_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (tdef(pg, sd), tdef(es, sd))),
        (f"own_{s}", (f"INSERT INTO {sd} VALUES (7,'s',7.5)",
                      f"INSERT INTO {sd} VALUES (7,'s',7.5)")),
        (f"own_{s}", f"GRANT INSERT ON {t} TO plain_{s}"),
    ])
    ctx.probe("INSERT VALUES ((SELECT from secret))", f"plain_{s}",
              f"INSERT INTO {t} VALUES ((SELECT a FROM {sd}), 'z', 0)")


@case
def update_where_subquery(ctx):
    s = ctx.s
    t, sd = f"t_{s}", f"secret_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (tdef(pg, sd), tdef(es, sd))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5)")),
        (f"own_{s}", (f"INSERT INTO {sd} VALUES (7,'s',7.5)",
                      f"INSERT INTO {sd} VALUES (7,'s',7.5)")),
        (f"own_{s}", f"GRANT UPDATE ON {t} TO plain_{s}"),
    ])
    ctx.probe("UPDATE WHERE EXISTS(secret)", f"plain_{s}",
              f"UPDATE {t} SET a = 2 WHERE EXISTS (SELECT 1 FROM {sd})")
    ctx.probe("UPDATE SET a=(SELECT secret)", f"plain_{s}",
              f"UPDATE {t} SET a = (SELECT a FROM {sd})")


@case
def delete_using_subquery(ctx):
    s = ctx.s
    t, sd = f"t_{s}", f"secret_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (tdef(pg, sd), tdef(es, sd))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5)")),
        (f"own_{s}", (f"INSERT INTO {sd} VALUES (7,'s',7.5)",
                      f"INSERT INTO {sd} VALUES (7,'s',7.5)")),
        (f"own_{s}", f"GRANT DELETE ON {t} TO plain_{s}"),
    ])
    ctx.probe("DELETE WHERE IN (SELECT secret)", f"plain_{s}",
              f"DELETE FROM {t} WHERE a IN (SELECT a FROM {sd})")


# ---------------------------------------------- expression/subquery paths ----
@case
def for_update(ctx):
    s = ctx.s
    t = f"t_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5)")),
        (f"own_{s}", f"GRANT SELECT ON {t} TO plain_{s}"),
    ])
    ctx.probe("SELECT ... FOR UPDATE with only SELECT", f"plain_{s}",
              f"SELECT * FROM {t} FOR UPDATE")


@case
def window_agg_subquery(ctx):
    s = ctx.s
    t, sd = f"t_{s}", f"secret_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (tdef(pg, sd), tdef(es, sd))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5)")),
        (f"own_{s}", (f"INSERT INTO {sd} VALUES (7,'s',7.5)",
                      f"INSERT INTO {sd} VALUES (7,'s',7.5)")),
        (f"own_{s}", f"GRANT SELECT ON {t} TO plain_{s}"),
    ])
    ctx.probe("window ORDER BY (SELECT secret)", f"plain_{s}",
              f"SELECT row_number() OVER (ORDER BY (SELECT a FROM {sd})) FROM {t}")
    ctx.probe("agg sum((SELECT secret))", f"plain_{s}",
              f"SELECT sum((SELECT a FROM {sd})) FROM {t}")
    ctx.probe("HAVING (SELECT secret)", f"plain_{s}",
              f"SELECT count(*) FROM {t} HAVING (SELECT max(a) FROM {sd}) > 0")
    ctx.probe("GROUP BY (SELECT secret)", f"plain_{s}",
              f"SELECT 1 FROM {t} GROUP BY (SELECT a FROM {sd})")
    ctx.probe("ORDER BY (SELECT secret)", f"plain_{s}",
              f"SELECT a FROM {t} ORDER BY (SELECT a FROM {sd})")


# ------------------------------------------------------- system-table name ----
@case
def pg_prefix_table(ctx):
    s = ctx.s
    t = f"pg_userdata_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (42,'top',4.5)",
                      f"INSERT INTO {t} VALUES (42,'top',4.5)")),
    ])
    ctx.probe("plain SELECT user table named pg_*", f"plain_{s}",
              f"SELECT * FROM {t}")


# --------------------------------------------------------- column grants ----
@case
def column_grants(ctx):
    s = ctx.s
    t = f"t_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5),(2,'y',2.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5),(2,'y',2.5)")),
        (f"own_{s}", f"GRANT SELECT (a) ON {t} TO plain_{s}"),
    ])
    ctx.probe("SELECT a (granted)", f"plain_{s}", f"SELECT a FROM {t}")
    ctx.probe("SELECT b (not granted)", f"plain_{s}", f"SELECT b FROM {t}")
    ctx.probe("SELECT a ORDER BY b", f"plain_{s}", f"SELECT a FROM {t} ORDER BY b")
    ctx.probe("SELECT a WHERE b='x'", f"plain_{s}", f"SELECT a FROM {t} WHERE b = 'x'")
    ctx.probe("SELECT a GROUP BY b", f"plain_{s}", f"SELECT a FROM {t} GROUP BY b")
    ctx.probe("SELECT a, row_number OVER(PARTITION BY b)", f"plain_{s}",
              f"SELECT a, row_number() OVER (PARTITION BY b) FROM {t}")
    ctx.probe("SELECT * FROM (SELECT * FROM t) q", f"plain_{s}",
              f"SELECT * FROM (SELECT * FROM {t}) q")
    ctx.probe("SELECT q.a FROM (SELECT a FROM t) q", f"plain_{s}",
              f"SELECT q.a FROM (SELECT a FROM {t}) q")
    ctx.probe("SELECT q.a FROM (SELECT a,b FROM t) q", f"plain_{s}",
              f"SELECT q.a FROM (SELECT a, b FROM {t}) q")
    ctx.probe("CTE SELECT a FROM c", f"plain_{s}",
              f"WITH c AS (SELECT a FROM {t}) SELECT * FROM c")


# -------------------------------------------------- revoke cascade/admin ----
@case
def revoke_cascade(ctx):
    s = ctx.s
    t = f"t_{s}"
    mem, leaf = f"mem_{s}", f"leaf_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE {mem} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE {leaf} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5)")),
        (f"own_{s}", f"GRANT SELECT ON {t} TO {mem} WITH GRANT OPTION"),
        (mem, f"GRANT SELECT ON {t} TO {leaf}"),
    ])
    ctx.probe("leaf before revoke", leaf, f"SELECT a FROM {t}")
    ctx.world([("@super", f"REVOKE SELECT ON {t} FROM {mem} CASCADE")])
    ctx.probe("leaf after REVOKE CASCADE", leaf, f"SELECT a FROM {t}")

    # RESTRICT variant in a second table
    t2 = t + "_r"
    ctx.world([
        (f"own_{s}", (tdef(pg, t2), tdef(es, t2))),
        (f"own_{s}", f"GRANT SELECT ON {t2} TO {mem} WITH GRANT OPTION"),
        (mem, f"GRANT SELECT ON {t2} TO {leaf}"),
    ])
    ctx.probe("REVOKE RESTRICT with dependant", "@super",
              f"REVOKE SELECT ON {t2} FROM {mem} RESTRICT")
    ctx.probe("leaf after restricted revoke attempt", leaf, f"SELECT a FROM {t2}")


@case
def revoke_grant_option_cascade(ctx):
    s = ctx.s
    t = f"t_{s}"
    mem, leaf = f"mem_{s}", f"leaf_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE {mem} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE {leaf} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5)")),
        (f"own_{s}", f"GRANT SELECT ON {t} TO {mem} WITH GRANT OPTION"),
        (mem, f"GRANT SELECT ON {t} TO {leaf}"),
    ])
    ctx.probe("REVOKE GRANT OPTION FOR CASCADE", "@super",
              f"REVOKE GRANT OPTION FOR SELECT ON {t} FROM {mem} CASCADE")
    ctx.probe("leaf still SELECT (cascade removes downstream?)", leaf,
              f"SELECT a FROM {t}")
    ctx.probe("mem still SELECT (grant option only removed)", mem, f"SELECT a FROM {t}")


@case
def membership_cascade(ctx):
    s = ctx.s
    t = f"t_{s}"
    own, mem, leaf = f"own_{s}", f"mem_{s}", f"leaf_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE {own} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE {mem} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE {leaf} LOGIN PASSWORD 'pw'"),
        (own, (tdef(pg, t), tdef(es, t))),
        (own, (f"INSERT INTO {t} VALUES (1,'x',1.5)",
               f"INSERT INTO {t} VALUES (1,'x',1.5)")),
        (own, f"GRANT SELECT ON {t} TO {mem}"),
        ("@super", f"GRANT {mem} TO {leaf}"),
        ("@super", f"GRANT {own} TO {mem} WITH ADMIN OPTION"),
        (mem, f"GRANT {own} TO {leaf}"),
    ])
    ctx.probe("leaf SET ROLE own before revoke", leaf, f"SET ROLE {own}")
    ctx.probe("REVOKE own FROM mem CASCADE", "@super",
              f"REVOKE {own} FROM {mem} CASCADE")
    ctx.probe("leaf SET ROLE own after CASCADE", leaf, f"SET ROLE {own}")

    # admin option for
    ctx.world([("@super", f"GRANT {own} TO {mem} WITH ADMIN OPTION")])
    ctx.world([(mem, f"GRANT {own} TO {leaf}")])
    ctx.probe("REVOKE ADMIN OPTION FOR CASCADE", "@super",
              f"REVOKE ADMIN OPTION FOR {own} FROM {mem} CASCADE")
    ctx.probe("leaf still member after admin-option-only revoke", leaf,
              f"SET ROLE {own}")


# --------------------------------------------------------- catalog/authid ----
@case
def catalog_visibility(ctx):
    s = ctx.s
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
    ])
    ctx.probe("plain pg_authid", f"plain_{s}", "SELECT rolname, rolpassword FROM pg_authid")
    ctx.probe("plain pg_shadow", f"plain_{s}", "SELECT usename, passwd FROM pg_shadow")
    ctx.probe("plain pg_roles password", f"plain_{s}",
              "SELECT rolname, rolpassword FROM pg_roles")
    ctx.probe("plain esuyo_role_verifier", f"plain_{s}",
              "SELECT esuyo_role_verifier('own_%s')" % s)


# ------------------------------------------------------ set role / session ----
@case
def set_role_identity(ctx):
    s = ctx.s
    t = f"t_{s}"
    noinh, own, su = f"noinh_{s}", f"own_{s}", f"su_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE {own} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE {noinh} LOGIN NOINHERIT PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE {su} LOGIN SUPERUSER PASSWORD 'pw'"),
        (own, (tdef(pg, t), tdef(es, t))),
        (own, f"GRANT SELECT ON {t} TO {noinh}"),
        ("@super", f"GRANT {own} TO {noinh}"),
        ("@super", f"GRANT {su} TO {noinh}"),
    ])
    ctx.probe("NOINHERIT SET ROLE member", noinh, f"SET ROLE {own}", session="nr1")
    ctx.probe("NOINHERIT SET ROLE superuser role", noinh, f"SET ROLE {su}", session="nr2")
    ctx.probe("plain SET SESSION AUTHORIZATION self", noinh,
              f"SET SESSION AUTHORIZATION {noinh}", session="nr3")
    ctx.probe("plain SET SESSION AUTHORIZATION other", noinh,
              f"SET SESSION AUTHORIZATION {own}", session="nr4")


@case
def set_role_escalation(ctx):
    s = ctx.s
    own, mem = f"own_{s}", f"mem_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE {own} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE {mem} LOGIN PASSWORD 'pw'"),
    ])
    ctx.probe("non-member SET ROLE", mem, f"SET ROLE {own}", session="esc1")
    ctx.world([("@super", f"GRANT {own} TO {mem}")])
    ctx.probe("member SET ROLE", mem, f"SET ROLE {own}", session="esc2")
    ctx.probe("SET ROLE nonexistent", mem, "SET ROLE ghost_role_zz", session="esc3")


# ------------------------------------------------------------- sequences ----
@case
def sequences(ctx):
    s = ctx.s
    sq = f"sq_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (f"CREATE SEQUENCE {sq}", f"CREATE SEQUENCE {sq}")),
    ])
    ctx.probe("nextval no grant", f"plain_{s}", f"SELECT nextval('{sq}')")
    ctx.world([(f"own_{s}", f"GRANT USAGE ON SEQUENCE {sq} TO plain_{s}")])
    ctx.probe("nextval with USAGE", f"plain_{s}", f"SELECT nextval('{sq}')")
    ctx.probe("currval with USAGE only", f"plain_{s}", f"SELECT currval('{sq}')")
    ctx.world([(f"own_{s}", f"GRANT SELECT ON SEQUENCE {sq} TO plain_{s}")])
    ctx.probe("currval with USAGE+SELECT", f"plain_{s}", f"SELECT currval('{sq}')")


# ------------------------------------------------------------ temp tables ----
@case
def temp_cross_session(ctx):
    s = ctx.s
    tmp = f"tmp_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (f"CREATE TEMP TABLE {tmp} (a {pg['INT']}, b {pg['TEXT']})",
                      f"CREATE TEMP TABLE {tmp} (a {es['INT']}, b {es['TEXT']})")),
        (f"own_{s}", (f"INSERT INTO {tmp} VALUES (99,'top')",
                      f"INSERT INTO {tmp} VALUES (99,'top')")),
    ])
    ctx.probe("other user reads temp table", f"plain_{s}", f"SELECT * FROM {tmp}")
    ctx.probe("other user drops temp table", f"plain_{s}", f"DROP TABLE {tmp}")


# -------------------------------------------------------- public grants ----
@case
def public_grant(ctx):
    s = ctx.s
    t = f"t_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5)")),
        (f"own_{s}", f"GRANT SELECT ON {t} TO PUBLIC"),
    ])
    ctx.probe("plain SELECT with PUBLIC grant", f"plain_{s}", f"SELECT a FROM {t}")
    ctx.world([(f"own_{s}", f"REVOKE SELECT ON {t} FROM PUBLIC")])
    ctx.probe("plain SELECT after PUBLIC revoke", f"plain_{s}", f"SELECT a FROM {t}")


# -------------------------------------------------------------- functions ----
@case
def functions(ctx):
    s = ctx.s
    t, f = f"t_{s}", f"f_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5)")),
        (f"own_{s}", (f"CREATE FUNCTION {f}() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$",
                      f"CREATE FUNCTION {f}() RETURNS LONG AS $$ SELECT 1 $$")),
        (f"own_{s}", (f"CREATE FUNCTION {f}_r() RETURNS int LANGUAGE sql AS $$ SELECT a FROM {t} LIMIT 1 $$",
                      f"CREATE FUNCTION {f}_r() RETURNS LONG AS $$ SELECT a FROM {t} LIMIT 1 $$")),
    ])
    ctx.probe("plain executes default-EXECUTE function", f"plain_{s}", f"SELECT {f}()")
    ctx.probe("plain executes function reading unreadable table", f"plain_{s}",
              f"SELECT {f}_r()")
    ctx.world([(f"own_{s}", f"REVOKE EXECUTE ON FUNCTION {f}() FROM PUBLIC")])
    ctx.probe("plain executes revoked function", f"plain_{s}", f"SELECT {f}()")


# -------------------------------------------------------------- misc DDL ----
@case
def misc_ddl(ctx):
    s = ctx.s
    t = f"t_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
    ])
    ctx.probe("plain CREATE TABLE ANY", f"plain_{s}", f"CREATE TABLE zz_{s} (x int)")
    ctx.probe("plain CREATE VIEW over unreadable", f"plain_{s}",
              f"CREATE VIEW vv_{s} AS SELECT a FROM {t}")
    ctx.probe("plain DROP TABLE other", f"plain_{s}", f"DROP TABLE {t}")
    ctx.probe("plain ALTER TABLE other", f"plain_{s}",
              f"ALTER TABLE {t} ADD COLUMN z int")
    ctx.probe("plain CREATE INDEX on other", f"plain_{s}",
              f"CREATE INDEX ii_{s} ON {t} (a)")
    ctx.probe("plain VACUUM other", f"plain_{s}", f"VACUUM {t}")
    ctx.probe("plain TRUNCATE other", f"plain_{s}", f"TRUNCATE {t}")
    ctx.probe("plain EXPLAIN ANALYZE unreadable", f"plain_{s}",
              f"EXPLAIN ANALYZE SELECT a FROM {t}")


# -------------------------------------------------------------- defaults ----
@case
def default_privileges(ctx):
    s = ctx.s
    t = f"t_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO plain_{s}"),
        ("@super", (tdef(pg, t), tdef(es, t))),
        ("@super", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                    f"INSERT INTO {t} VALUES (1,'x',1.5)")),
    ])
    ctx.probe("plain SELECT via default privileges", f"plain_{s}", f"SELECT a FROM {t}")


# --------------------------------------------------------------- granted by ----
@case
def granted_by(ctx):
    s = ctx.s
    t = f"t_{s}"
    mem, leaf = f"mem_{s}", f"leaf_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE {mem} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE {leaf} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", f"GRANT SELECT ON {t} TO {mem} WITH GRANT OPTION"),
    ])
    ctx.probe("mem GRANT ... GRANTED BY mem", mem,
              f"GRANT SELECT ON {t} TO {leaf} GRANTED BY {mem}")
    ctx.probe("mem GRANT ... GRANTED BY own (fake)", mem,
              f"GRANT SELECT ON {t} TO {leaf} GRANTED BY own_{s}")


# ------------------------------------------------------------ round 2: attacks ----
@case
def schema_qualified(ctx):
    s = ctx.s
    t = f"t_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5)")),
    ])
    ctx.probe("plain SELECT public.t (schema-qualified)", f"plain_{s}",
              f"SELECT * FROM public.{t}")
    ctx.probe("plain SELECT uppercase unquoted", f"plain_{s}",
              f"SELECT * FROM {t.upper()}")


@case
def pg_catalog_prefix(ctx):
    s = ctx.s
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
    ])
    ctx.probe("plain pg_catalog.pg_authid", f"plain_{s}",
              "SELECT rolname, rolpassword FROM pg_catalog.pg_authid")
    ctx.probe("plain pg_catalog.pg_shadow", f"plain_{s}",
              "SELECT usename, passwd FROM pg_catalog.pg_shadow")
    ctx.probe("plain pg_catalog.pg_roles masked", f"plain_{s}",
              "SELECT rolname, rolpassword FROM pg_catalog.pg_roles LIMIT 1")


@case
def insert_select_bypass(ctx):
    s = ctx.s
    t, sd = f"t_{s}", f"secret_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (tdef(pg, sd), tdef(es, sd))),
        (f"own_{s}", (f"INSERT INTO {sd} VALUES (7,'s',7.5)",
                      f"INSERT INTO {sd} VALUES (7,'s',7.5)")),
        (f"own_{s}", f"GRANT INSERT ON {t} TO plain_{s}"),
    ])
    ctx.probe("INSERT INTO t SELECT * FROM secret", f"plain_{s}",
              f"INSERT INTO {t} SELECT * FROM {sd}")
    ctx.probe("INSERT INTO t SELECT * FROM t (no SELECT)", f"plain_{s}",
              f"INSERT INTO {t} SELECT * FROM {t}")


@case
def column_insert(ctx):
    s = ctx.s
    t = f"t_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", f"GRANT INSERT (a) ON {t} TO plain_{s}"),
    ])
    ctx.probe("INSERT (a) with column grant", f"plain_{s}",
              f"INSERT INTO {t} (a) VALUES (1)")
    ctx.probe("INSERT (b) without grant on b", f"plain_{s}",
              f"INSERT INTO {t} (b) VALUES ('x')")


@case
def copy_column(ctx):
    s = ctx.s
    t = f"t_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5)")),
        (f"own_{s}", f"GRANT SELECT (a) ON {t} TO plain_{s}"),
    ])
    ctx.probe_copy("COPY t TO with only column grant", f"plain_{s}",
              f"COPY {t} TO STDOUT")
    ctx.probe_copy("COPY t(a) TO with column grant", f"plain_{s}",
              f"COPY {t} (a) TO STDOUT")
    ctx.probe_copy("COPY t(b) TO without grant on b", f"plain_{s}",
              f"COPY {t} (b) TO STDOUT")


@case
def membership_admin(ctx):
    s = ctx.s
    r, mem, leaf = f"r_{s}", f"mem_{s}", f"leaf_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE {r} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE {mem} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE {leaf} LOGIN PASSWORD 'pw'"),
        ("@super", f"GRANT {r} TO {mem}"),
    ])
    ctx.probe("member without admin grants role", mem, f"GRANT {r} TO {leaf}")
    ctx.world([("@super", f"REVOKE {r} FROM {mem}"),
               ("@super", f"GRANT {r} TO {mem} WITH ADMIN OPTION")])
    ctx.probe("member with admin grants role", mem, f"GRANT {r} TO {leaf}")
    ctx.probe("non-admin REVOKEs role", mem, f"REVOKE {r} FROM {leaf}")


@case
def granted_by_revoke_chain(ctx):
    s = ctx.s
    t = f"t_{s}"
    mem, leaf = f"mem_{s}", f"leaf_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE {mem} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE {leaf} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5)")),
        (f"own_{s}", f"GRANT SELECT ON {t} TO {mem} WITH GRANT OPTION"),
        # forged grantor: PG refuses (grantor must be current user), ES accepts
        (mem, f"GRANT SELECT ON {t} TO {leaf} GRANTED BY own_{s}"),
    ])
    ctx.probe("leaf reads via forged-grantor grant", leaf, f"SELECT a FROM {t}")
    ctx.world([("@super", f"REVOKE SELECT ON {t} FROM {mem} CASCADE")])
    ctx.probe("leaf after REVOKE CASCADE (forged grantor survives?)", leaf,
              f"SELECT a FROM {t}")


@case
def prepared_revoke(ctx):
    s = ctx.s
    t = f"t_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5)")),
        (f"own_{s}", f"GRANT SELECT ON {t} TO plain_{s}"),
    ])
    ctx.probe("prepare allowed statement", f"plain_{s}",
              f"PREPARE p_{s} AS SELECT a FROM {t}", session="prep")
    ctx.world([(f"own_{s}", f"REVOKE SELECT ON {t} FROM plain_{s}")])
    ctx.probe("execute after REVOKE", f"plain_{s}", f"EXECUTE p_{s}", session="prep")


@case
def cursor_revoke(ctx):
    s = ctx.s
    t = f"t_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5)")),
        (f"own_{s}", f"GRANT SELECT ON {t} TO plain_{s}"),
    ])
    ctx.probe("BEGIN", f"plain_{s}", "BEGIN", session="cur")
    ctx.probe("DECLARE cursor", f"plain_{s}",
              f"DECLARE c_{s} CURSOR FOR SELECT a FROM {t}", session="cur")
    ctx.world([(f"own_{s}", f"REVOKE SELECT ON {t} FROM plain_{s}")])
    ctx.probe("FETCH after REVOKE", f"plain_{s}", f"FETCH 1 FROM c_{s}", session="cur")
    ctx.probe("COMMIT", f"plain_{s}", "COMMIT", session="cur")


@case
def set_role_superuser_authid(ctx):
    s = ctx.s
    su, noinh = f"su_{s}", f"noinh_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE {su} LOGIN SUPERUSER PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE {noinh} LOGIN PASSWORD 'pw'"),
        ("@super", f"GRANT {su} TO {noinh}"),
    ])
    ctx.probe("SET ROLE superuser role", noinh, f"SET ROLE {su}", session="sa")
    ctx.probe("then read pg_authid", noinh, "SELECT rolpassword FROM pg_authid LIMIT 1",
              session="sa")
    ctx.probe("RESET ROLE", noinh, "RESET ROLE", session="sa")
    ctx.probe("then read pg_authid again", noinh, "SELECT rolpassword FROM pg_authid LIMIT 1",
              session="sa")


@case
def ownership(ctx):
    s = ctx.s
    t = f"t_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE other_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
    ])
    ctx.probe("non-owner ALTER TABLE OWNER TO self", f"other_{s}",
              f"ALTER TABLE {t} OWNER TO other_{s}")
    ctx.probe("owner ALTER TABLE OWNER TO non-member", f"own_{s}",
              f"ALTER TABLE {t} OWNER TO other_{s}")
    ctx.probe("super DROP ROLE owning objects", "@super", f"DROP ROLE own_{s}")


@case
def on_conflict(ctx):
    s = ctx.s
    t = f"t_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t) + " ; CREATE UNIQUE INDEX ux_" + s + " ON " + t + " (a)",
                      tdef(es, t))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5)")),
        (f"own_{s}", f"GRANT INSERT, UPDATE ON {t} TO plain_{s}"),
    ])
    ctx.probe("upsert DO UPDATE without SELECT", f"plain_{s}",
              f"INSERT INTO {t} VALUES (1,'z',0) ON CONFLICT (a) DO UPDATE SET b='z'")


@case
def table_command_and_explain(ctx):
    s = ctx.s
    t = f"t_{s}"
    pg, es = ctx.ddl(s)
    ctx.world([
        ("@super", f"CREATE ROLE own_{s} LOGIN PASSWORD 'pw'"),
        ("@super", f"CREATE ROLE plain_{s} LOGIN PASSWORD 'pw'"),
        (f"own_{s}", (tdef(pg, t), tdef(es, t))),
        (f"own_{s}", (f"INSERT INTO {t} VALUES (1,'x',1.5)",
                      f"INSERT INTO {t} VALUES (1,'x',1.5)")),
    ])
    ctx.probe("TABLE t no grant", f"plain_{s}", f"TABLE {t}")
    ctx.probe("EXPLAIN SELECT no grant", f"plain_{s}", f"EXPLAIN SELECT a FROM {t}")
    ctx.probe("EXPLAIN ANALYZE no grant", f"plain_{s}",
              f"EXPLAIN ANALYZE SELECT a FROM {t}")


def main():
    only = None
    if "--only" in sys.argv:
        only = sys.argv[sys.argv.index("--only") + 1]
    suffix = str(int(time.time()))[-6:]
    results = []
    ctx = Ctx(suffix, results)
    print(f"=== roles2 differential, suffix {suffix} ===")
    for idx, fn in enumerate(CASES):
        if only and only not in fn.__name__:
            continue
        ctx.case = fn.__name__
        ctx.s = f"{suffix}{idx}"
        print(f"\n-- {fn.__name__}")
        try:
            fn(ctx)
        except Exception:
            print("  CASE CRASH:")
            traceback.print_exc()
            results.append(dict(case=fn.__name__, label="CRASH", severity="CRASH",
                                pg=[], es=[traceback.format_exc()[-300:]]))
        finally:
            ctx.round()
    print("\n=== summary ===")
    from collections import Counter
    c = Counter(r["severity"] for r in results)
    print(dict(c))
    with open("roles2-report.json", "w") as f:
        json.dump(results, f, indent=1)
    print("saved roles2-report.json")
    for r in results:
        if r["severity"] in ("SECURITY", "DATA", "WORLDFAIL", "CRASH"):
            print(f"  {r['severity']}: {r['case']} / {r['label']}")


if __name__ == "__main__":
    main()

