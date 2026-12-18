"""Shared helpers for the roles@runtime review (round 3).

Oracle targets (loopback only, on miguel@192.168.5.40):
  PG  : PostgreSQL 18 on 127.0.0.1:19900 (scram), superuser 'miguel'/'pgpw'
  ESU : esuyo-server on 127.0.0.1:19910 (scram), bootstrap 'esuyo'/'bootpw'

Ports 19900-19949 are reserved for review-roles3.
"""
from __future__ import annotations
import json
import psycopg

PG_DSN = "host=127.0.0.1 port=19900 user=miguel password=pgpw dbname=postgres"
ES_DSN = "host=127.0.0.1 port=19910 user={user} password={pw} dbname=esuyo"
CLASS_ORDER = {"SECURITY": 0, "AVAIL": 1, "MSG": 2, "OK": 3, "INFO": 4}


def pgconn(user="miguel"):
    return psycopg.connect(PG_DSN.replace("user=miguel", "user=" + user),
                           autocommit=True, connect_timeout=5)


def esconn(user="esuyo", pw="bootpw", **kw):
    dsn = ES_DSN.format(user=user, pw=pw)
    for k, v in kw.items():
        dsn += " " + k + "=" + str(v)
    return psycopg.connect(dsn, autocommit=True, connect_timeout=5)


def outcome(fn):
    """Run fn(); return ('ok', marker) or ('err', sqlstate, msg)."""
    try:
        r = fn()
        if r is None:
            return ("ok", "")
        if isinstance(r, (list, tuple)):
            return ("ok", "rows:%d" % len(r))
        tag = getattr(r, "statusmessage", "")
        return ("ok", str(tag or getattr(r, "rowcount", "") or ""))
    except psycopg.Error as e:
        return ("err", e.sqlstate or "?????", str(e).split("\n")[0][:200])
    except Exception as e:
        return ("err", "XXXX", type(e).__name__ + ": " + str(e)[:160])


def cls(out):
    return out[0] if out[0] == "ok" else (out[1][:2] if len(out[1]) >= 2 else out[1])


def classify(pg, es):
    pallow, eallow = pg[0] == "ok", es[0] == "ok"
    if pallow == eallow:
        if pallow:
            return ("OK", "")
        if cls(pg) == cls(es):
            return ("OK", "")
        return ("MSG", "PG %s vs ES %s" % (pg[1], es[1]))
    if eallow and not pallow:
        return ("SECURITY", "ES allowed, PG denied (%s)" % (pg[1],))
    return ("AVAIL", "ES denied (%s), PG allowed" % (es[1],))


class Result:
    def __init__(self):
        self.rows = []

    def add(self, group, label, pg, es, note=""):
        sev, auto = classify(pg, es)
        if note:
            auto = (auto + " | " + note).strip(" |")
        self.rows.append(dict(group=group, label=label, pg=list(pg), es=list(es),
                              severity=sev, note=auto))
        return sev

    def info(self, group, label, detail):
        self.rows.append(dict(group=group, label=label, pg=[], es=[],
                              severity="INFO", note=detail))

    def summary(self):
        from collections import Counter
        return dict(Counter(r["severity"] for r in self.rows))

    def save(self, path):
        with open(path, "w", encoding="utf-8") as f:
            json.dump(self.rows, f, indent=1, default=str)

    def defects(self):
        return [r for r in self.rows if r["severity"] in ("SECURITY", "AVAIL")]
