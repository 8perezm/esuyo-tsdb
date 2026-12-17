#!/usr/bin/env python3
"""Superuser attribute inheritance through role membership (round 4)."""
import json
import psycopg

PG = "host=127.0.0.1 port=19900 user=miguel password=pgpw dbname=postgres"
ES = "host=127.0.0.1 port=19910 user=esuyo password=bootpw dbname=esuyo"
Q = chr(39)
out = {}

for label, dsn, port, db in (("PG", PG, 19900, "postgres"), ("ES", ES, 19910, "esuyo")):
    c = psycopg.connect(dsn, autocommit=True, connect_timeout=5)
    setup = []
    for sql in [
        "DROP ROLE IF EXISTS su4",
        "DROP ROLE IF EXISTS m_inh",
        "DROP ROLE IF EXISTS m_noinh",
        "CREATE ROLE su4 LOGIN SUPERUSER PASSWORD " + Q + "pw" + Q,
        "CREATE ROLE m_inh LOGIN PASSWORD " + Q + "pw" + Q,
        "CREATE ROLE m_noinh LOGIN NOINHERIT PASSWORD " + Q + "pw" + Q,
        "GRANT su4 TO m_inh",
        "GRANT su4 TO m_noinh",
    ]:
        try:
            c.execute(sql)
            setup.append((sql, "ok"))
        except Exception as e:
            setup.append((sql, "err " + (getattr(e, "sqlstate", "?") or "?") + " " + str(e).splitlines()[0][:120]))
    out[label] = {"setup": setup, "users": {}}
    for user in ("m_inh", "m_noinh"):
        cc = psycopg.connect(host="127.0.0.1", port=port, user=user, password="pw",
                             dbname=db, autocommit=True, connect_timeout=5)
        def t(sql):
            try:
                r = cc.execute(sql).fetchall()
                return ("ok", str(r)[:80])
            except Exception as e:
                return ("err", (getattr(e, "sqlstate", "?") or "?") + " " + str(e).splitlines()[0][:110])
        rec = {}
        rec["direct_pg_authid"] = t("SELECT rolpassword FROM pg_authid LIMIT 1")
        rec["direct_create_role"] = t("CREATE ROLE probe_%s_%s LOGIN" % (label.lower(), user))
        rec["set_role_su"] = t("SET ROLE su4")
        rec["authid_after_set"] = t("SELECT rolpassword FROM pg_authid LIMIT 1")
        rec["reset_role"] = t("RESET ROLE")
        rec["authid_after_reset"] = t("SELECT rolpassword FROM pg_authid LIMIT 1")
        rec["create_after_reset"] = t("CREATE ROLE probe2_%s_%s LOGIN" % (label.lower(), user))
        cc.close()
        out[label]["users"][user] = rec
    cleanup = []
    for sql in [
        "DROP ROLE IF EXISTS probe_pg_m_inh", "DROP ROLE IF EXISTS probe_pg_m_noinh",
        "DROP ROLE IF EXISTS probe2_pg_m_inh", "DROP ROLE IF EXISTS probe2_pg_m_noinh",
        "DROP ROLE IF EXISTS probe_es_m_inh", "DROP ROLE IF EXISTS probe_es_m_noinh",
        "DROP ROLE IF EXISTS probe2_es_m_inh", "DROP ROLE IF EXISTS probe2_es_m_noinh",
        "DROP ROLE IF EXISTS su4", "DROP ROLE IF EXISTS m_inh", "DROP ROLE IF EXISTS m_noinh",
    ]:
        try:
            c.execute(sql)
        except Exception:
            pass
    c.close()

print(json.dumps(out, indent=1))
json.dump(out, open("superuser_inherit.json", "w"), indent=1)
