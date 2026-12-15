#!/usr/bin/env python3
"""Minimal REVOKE SELECT check on esuyo SCRAM 19910."""
import json
import psycopg

ES = "host=127.0.0.1 port=19910 user=esuyo password=bootpw dbname=esuyo"
Q = chr(39)
out = {}
c = psycopg.connect(ES, autocommit=True, connect_timeout=5)
def q(conn, sql):
    try:
        r = conn.execute(sql).fetchall()
        return ["ok", str(r)[:120]]
    except Exception as e:
        return ["err", (getattr(e, "sqlstate", "?") or "?") + " " + str(e).splitlines()[0][:140]]
setup = []
for sql in [
    "DROP TABLE IF EXISTS rv_t",
    "CREATE TABLE rv_t (a LONG)",
    "INSERT INTO rv_t VALUES (1), (2)",
    "DROP ROLE IF EXISTS rv_r",
    "CREATE ROLE rv_r LOGIN PASSWORD " + Q + "rvpw" + Q,
    "GRANT SELECT ON rv_t TO rv_r",
]:
    setup.append([sql, q(c, sql)])
out["setup"] = setup

def as_r():
    cc = psycopg.connect(host="127.0.0.1", port=19910, user="rv_r", password="rvpw",
                         dbname="esuyo", autocommit=True, connect_timeout=5)
    return cc

rc = as_r()
out["before_revoke_select"] = q(rc, "SELECT a FROM rv_t")
rc.close()
out["revoke_stmt"] = q(c, "REVOKE SELECT ON rv_t FROM rv_r")
out["after_revoke_select"] = q(as_r(), "SELECT a FROM rv_t")
# grant again, revoke with explicit RESTRICT, re-check
out["regrant"] = q(c, "GRANT SELECT ON rv_t TO rv_r")
out["after_grant_select"] = q(as_r(), "SELECT a FROM rv_t")
out["revoke_restrict"] = q(c, "REVOKE SELECT ON rv_t FROM rv_r RESTRICT")
out["after_revoke_restrict_select"] = q(as_r(), "SELECT a FROM rv_t")
# check catalog state via pg_roles? not grants; try grant statement again behavior
out["grant_after_revoke"] = q(c, "GRANT SELECT ON rv_t TO rv_r")
out["after_second_grant"] = q(as_r(), "SELECT a FROM rv_t")
out["revoke_second"] = q(c, "REVOKE SELECT ON rv_t FROM rv_r")
out["after_second_revoke"] = q(as_r(), "SELECT a FROM rv_t")
print(json.dumps(out, indent=1))
json.dump(out, open("revoke_check.json", "w"), indent=1)
