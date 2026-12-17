"""Shared helpers for the round-5 independent roles/privileges/auth review.

Oracle / target endpoints (loopback only, on miguel@192.168.5.40):
  PG  : PostgreSQL 18.7 on 127.0.0.1:19951 (scram), superuser 'miguel'/'pgpw'
  ES  : esuyo-server on 127.0.0.1:19952 (scram, bootstrap 'esuyo'/'bootpw')
        and 127.0.0.1:19953 (trust) on this branch's release build.
All ports 19950-19999 are reserved for this review.
"""
from __future__ import annotations
import json
import os
import subprocess
import time
import psycopg

ROOT = os.environ.get("R5ROOT", os.path.expanduser("~/bench/wt-review-roles5-srv"))
BIN = os.path.join(ROOT, "target/release/esuyo-server")
PG_DSN = "host=127.0.0.1 port=19951 user=miguel password=pgpw dbname=postgres"
ES_DSN = "host=127.0.0.1 port=19952 user={user} password={pw} dbname=esuyo"
ES_TRUST_DSN = "host=127.0.0.1 port=19953 user={user} dbname=esuyo"
CLASS_ORDER = {"SECURITY": 0, "AVAIL": 1, "MSG": 2, "OK": 3, "INFO": 4}

# SQLSTATEs that mean "denied" on either engine.
DENIED = {"42501", "28000", "28P01", "0A000", "42601"}


def pgconn(user="miguel", pw="pgpw", db="postgres", **kw):
    dsn = f"host=127.0.0.1 port=19951 user={user} password={pw} dbname={db}"
    for k, v in kw.items():
        dsn += f" {k}={v}"
    return psycopg.connect(dsn, autocommit=True, connect_timeout=5)


def esconn(user="esuyo", pw="bootpw", **kw):
    dsn = ES_DSN.format(user=user, pw=pw)
    for k, v in kw.items():
        dsn += " " + k + "=" + str(v)
    return psycopg.connect(dsn, autocommit=True, connect_timeout=5)


def estrust(user="esuyo", **kw):
    dsn = ES_TRUST_DSN.format(user=user)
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

    def fact(self, group, label, es, expected, note=""):
        """Non-differential assertion: compare ES outcome to expected ('ok'/'err')."""
        got = es[0]
        sev = "OK" if got == expected else "SECURITY"
        self.rows.append(dict(group=group, label=label, pg=[], es=list(es),
                              severity=sev, note=(note + " | " if note else "") +
                              f"expected={expected} got={got}"))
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


def fresh_dir(name):
    d = os.path.join(ROOT, "run", name)
    os.makedirs(d, exist_ok=True)
    return d


def start_es(name, port, auth="trust", **extra):
    d = fresh_dir(name)
    args = [BIN, "--data-dir", d, "--listen", f"127.0.0.1:{port}"]
    if auth == "trust":
        args += ["--auth", "trust", "--user", "esuyo"]
    else:
        args += ["--auth", "scram", "--user", "esuyo",
                 "--password-file", os.path.join(ROOT, "run/es_pw")]
    for k, v in extra.items():
        args += [k.replace("_", "-"), str(v)]
    log = open(os.path.join(d, "harness.log"), "w")
    p = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    for _ in range(100):
        try:
            if auth == "trust":
                estrust("esuyo", port=port).close()
            else:
                psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo password=bootpw "
                                f"dbname=esuyo connect_timeout=1").close()
            break
        except Exception:
            if p.poll() is not None:
                break
            time.sleep(0.1)
    return p, d


def stop_es(p):
    if p is None:
        return
    try:
        p.terminate()
        p.wait(timeout=10)
    except Exception:
        try:
            p.kill()
            p.wait(timeout=5)
        except Exception:
            pass
