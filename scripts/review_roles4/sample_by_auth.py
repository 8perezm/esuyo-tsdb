#!/usr/bin/env python3
"""SAMPLE BY privilege check on esuyo SCRAM 19910."""
import json
import psycopg

ES = "host=127.0.0.1 port=19910 user=esuyo password=bootpw dbname=esuyo"
Q = chr(39)
out = {}
c = psycopg.connect(ES, autocommit=True, connect_timeout=5)
setup = []
for sql in [
    "DROP TABLE IF EXISTS sbt", "DROP TABLE IF EXISTS sbu",
    "CREATE TABLE sbt (ts TIMESTAMP, a LONG)",
    "CREATE TABLE sbu (ts TIMESTAMP, a LONG)",
    "INSERT INTO sbt VALUES (TIMESTAMP '2026-01-01 00:00:00', 1)",
    "INSERT INTO sbu VALUES (TIMESTAMP '2026-01-01 00:00:00', 2)",
    "DROP ROLE IF EXISTS sb_sel",
    "CREATE ROLE sb_sel LOGIN PASSWORD " + Q + "pw" + Q,
    "GRANT SELECT ON sbt TO sb_sel",
]:
    try:
        c.execute(sql)
        setup.append((sql, "ok"))
    except Exception as e:
        setup.append((sql, "err " + str(e).splitlines()[0][:140]))
out["setup"] = setup
cc = psycopg.connect(host="127.0.0.1", port=19910, user="sb_sel", password="pw",
                     dbname="esuyo", autocommit=True, connect_timeout=5)
res = {}
for label, sql in [
    ("sample_granted", "SELECT count(*) FROM sbt SAMPLE BY 1h"),
    ("sample_ungranted", "SELECT count(*) FROM sbu SAMPLE BY 1h"),
    ("sample_ungranted_ts", "SELECT ts FROM sbu SAMPLE BY 1h"),
    ("asof_granted_ungranted", "SELECT sbt.a FROM sbt ASOF JOIN sbu ON sbt.ts = sbu.ts"),
]:
    try:
        r = cc.execute(sql).fetchall()
        res[label] = ["ok", str(r)[:120]]
    except Exception as e:
        res[label] = ["err", (getattr(e, "sqlstate", "?") or "?") + " " + str(e).splitlines()[0][:140]]
cc.close()
out["results"] = res
print(json.dumps(out, indent=1))
json.dump(out, open("sample_by_auth.json", "w"), indent=1)
