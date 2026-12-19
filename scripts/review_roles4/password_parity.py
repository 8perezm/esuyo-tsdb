"""Password / authentication parity: real PostgreSQL 18 vs esuyo-server.

Both engines run SCRAM-SHA-256 over TCP on loopback. Each case creates an
identical role on both, then attempts a login with a chosen password and
compares accept/reject + SQLSTATE class. Passwords with unicode are sent as
exact UTF-8 bytes; psycopg applies no SASLprep client-side.

Run on the server:
  PYTHONPATH=$HOME/bench/pyclient python3 password_parity.py
"""
from __future__ import annotations
import json
import sys
import time
import psycopg
from util import Result, outcome, PG_DSN

ES_HOST, ES_PORT, ES_DB = "127.0.0.1", 19910, "esuyo"
PG_HOST, PG_PORT, PG_DB = "127.0.0.1", 19900, "postgres"
PG_SUPER_PW = "pgpw"
ES_SUPER_PW = "bootpw"


def pg_admin():
    return psycopg.connect(host=PG_HOST, port=PG_PORT, user="miguel",
                           password=PG_SUPER_PW, dbname=PG_DB,
                           autocommit=True, connect_timeout=5)


def es_admin():
    return psycopg.connect(host=ES_HOST, port=ES_PORT, user="esuyo",
                           password=ES_SUPER_PW, dbname=ES_DB,
                           autocommit=True, connect_timeout=5)


def pg_login(user, password, **extra):
    kw = dict(host=PG_HOST, port=PG_PORT, user=user, dbname=PG_DB,
              connect_timeout=5, **extra)
    if password is not None:
        kw["password"] = password
    return lambda: psycopg.connect(**kw)


def es_login(user, password, **extra):
    kw = dict(host=ES_HOST, port=ES_PORT, user=user, dbname=ES_DB,
              connect_timeout=5, **extra)
    if password is not None:
        kw["password"] = password
    return lambda: psycopg.connect(**kw)


def q_ident(name):
    # all role names here are simple lowercase identifiers
    return name


def create_role(admin, name, clause):
    """Drop if exists then create with the given option clause. Returns err or None."""
    try:
        admin.execute("DROP ROLE IF EXISTS %s" % q_ident(name))
    except Exception:
        pass
    try:
        admin.execute("CREATE ROLE %s LOGIN %s" % (q_ident(name), clause))
        return None
    except psycopg.Error as e:
        return (e.sqlstate, str(e).split("\n")[0])


def timed(fn):
    t0 = time.perf_counter()
    out = outcome(fn)
    return out, (time.perf_counter() - t0) * 1000.0


def main():
    res = Result()
    pg, es = pg_admin(), es_admin()
    try:
        # ---- 1. empty password ----
        for eng, adm in (("PG", pg), ("ES", es)):
            create_role(adm, "p_empty", "PASSWORD ''")
        res.add("password", "empty password / login with ''",
                outcome(pg_login("p_empty", "")), outcome(es_login("p_empty", "")))
        res.add("password", "empty password / login with wrong 'x'",
                outcome(pg_login("p_empty", "x")), outcome(es_login("p_empty", "x")))

        # ---- 2. NULL password ----
        for adm in (pg, es):
            create_role(adm, "p_null", "PASSWORD NULL")
        res.add("password", "NULL password / login with 'anything'",
                outcome(pg_login("p_null", "anything")), outcome(es_login("p_null", "anything")))

        # ---- 3. very long password ----
        longpw = "L" * 5000
        for adm in (pg, es):
            create_role(adm, "p_long", "PASSWORD '%s'" % longpw)
        res.add("password", "5000-char password / correct",
                outcome(pg_login("p_long", longpw)), outcome(es_login("p_long", longpw)))
        res.add("password", "5000-char password / wrong",
                outcome(pg_login("p_long", longpw[:-1] + "M")),
                outcome(es_login("p_long", longpw[:-1] + "M")))

        # ---- 4. unicode SASLprep (NFC create, NFD login) ----
        nfc = "p\u00e4ss"          # a-umlaut precomposed (NFC)
        nfd = "pa\u0308ss"         # a + combining diaeresis (NFD)
        for adm in (pg, es):
            create_role(adm, "p_uni", "PASSWORD '%s'" % nfc)
        res.add("saslprep", "NFC-stored password / NFD-presented",
                outcome(pg_login("p_uni", nfd)), outcome(es_login("p_uni", nfd)),
                note="PG applies SASLprep (NFC normalisation); esuyo has none")
        res.add("saslprep", "NFC-stored password / NFC-presented",
                outcome(pg_login("p_uni", nfc)), outcome(es_login("p_uni", nfc)))

        # Decisive case: store the NFD form. PG SASLprep-normalises it to NFC
        # at CREATE time, so an NFC (client-normalised) login succeeds. esuyo
        # stores the raw NFD bytes, so the NFC login fails.
        for adm in (pg, es):
            create_role(adm, "p_nfdstore", "PASSWORD '%s'" % nfd)
        res.add("saslprep", "NFD-stored password / NFC-presented",
                outcome(pg_login("p_nfdstore", nfc)), outcome(es_login("p_nfdstore", nfc)),
                note="PG normalises stored+presented to NFC (SASLprep); esuyo stores raw bytes")

        # ---- 5. unknown user vs wrong password (timing + class) ----
        p_unknown, t_pu = timed(pg_login("no_such_user_zz", "x"))
        p_wrong, t_pw = timed(pg_login("p_long", "x"))
        e_unknown, t_eu = timed(es_login("no_such_user_zz", "x"))
        e_wrong, t_ew = timed(es_login("p_long", "x"))
        res.add("enumeration", "unknown user -> error", p_unknown, e_unknown)
        res.add("enumeration", "wrong password -> error", p_wrong, e_wrong)
        res.info("enumeration", "timing ms (PG unknown/wrong, ES unknown/wrong)",
                 "PG %.2f/%.2f  ES %.2f/%.2f" % (t_pu, t_pw, t_eu, t_ew))

        # ---- 6. VALID UNTIL ----
        for adm in (pg, es):
            create_role(adm, "p_exp", "PASSWORD 'x' VALID UNTIL '2000-01-01'")
        res.add("valid_until", "expired VALID UNTIL / correct password",
                outcome(pg_login("p_exp", "x")), outcome(es_login("p_exp", "x")))
        for adm in (pg, es):
            create_role(adm, "p_future", "PASSWORD 'x' VALID UNTIL '2099-01-01'")
        res.add("valid_until", "future VALID UNTIL / correct password",
                outcome(pg_login("p_future", "x")), outcome(es_login("p_future", "x")))

        # ---- 7. NOLOGIN ----
        for adm in (pg, es):
            try:
                adm.execute("DROP ROLE IF EXISTS p_nologin")
            except Exception:
                pass
            try:
                adm.execute("CREATE ROLE p_nologin NOLOGIN PASSWORD 'x'")
            except Exception:
                pass
        res.add("nologin", "NOLOGIN role / login attempt",
                outcome(pg_login("p_nologin", "x")), outcome(es_login("p_nologin", "x")))

        # ---- 8. CONNECTION LIMIT ----
        for adm in (pg, es):
            create_role(adm, "p_limit", "PASSWORD 'x' CONNECTION LIMIT 1")
        pg_conns = []
        es_conns = []
        try:
            pg_conns.append(pg_login("p_limit", "x")())
            es_conns.append(es_login("p_limit", "x")())
            res.add("connlimit", "2nd connection over CONNECTION LIMIT 1",
                    outcome(pg_login("p_limit", "x")), outcome(es_login("p_limit", "x")))
        finally:
            for c in pg_conns + es_conns:
                try:
                    c.close()
                except Exception:
                    pass

    finally:
        try:
            pg.close()
        except Exception:
            pass
        try:
            es.close()
        except Exception:
            pass

    res.save("password_parity.json")
    print(json.dumps(res.summary(), indent=1))
    for r in res.rows:
        print("[%-8s] %s\n    PG=%s\n    ES=%s  %s" %
              (r["severity"], r["label"], r["pg"], r["es"], r["note"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
