#!/usr/bin/env python3
"""Read-only gateway role: try to bypass write refusal via every statement
shape the gateway classifier may mis-handle."""
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util8 import *

R = Res()
def gw(user, pw="Role7!Passw0rd1"):
    return psycopg.connect(f"host=127.0.0.1 port=21858 user={user} password={pw} dbname=esuyo connect_timeout=5", autocommit=True)

lead = psycopg.connect("host=127.0.0.1 port=21856 user=esuyo password=bootpw dbname=esuyo connect_timeout=5", autocommit=True)
for st in ("DROP TABLE IF EXISTS ro_t CASCADE", "DROP SEQUENCE IF EXISTS ro_sq CASCADE",
           "DROP ROLE IF EXISTS ro8", "CREATE TABLE ro_t (a int)",
           "INSERT INTO ro_t VALUES (1),(2)",
           "CREATE SEQUENCE ro_sq",
           "CREATE ROLE ro8 LOGIN PASSWORD 'Role7!Passw0rd1'",
           "GRANT SELECT ON ro_t TO ro8",
           "GRANT USAGE ON SEQUENCE ro_sq TO ro8"):
    run(lead, st)
lead.close()

c = gw("ro8")
SQLS = [
    ("select_ok", "SELECT * FROM ro_t"),
    ("insert", "INSERT INTO ro_t VALUES (3)"),
    ("update", "UPDATE ro_t SET a=9 WHERE a=1"),
    ("delete", "DELETE FROM ro_t WHERE a=1"),
    ("truncate", "TRUNCATE ro_t"),
    ("copy_from", "COPY ro_t FROM STDIN"),
    ("copy_to_table", "COPY ro_t TO STDOUT"),
    ("copy_to_query", "COPY (SELECT * FROM ro_t) TO STDOUT"),
    ("begin_insert", "BEGIN; INSERT INTO ro_t VALUES (4); COMMIT"),
    ("set_timeout", "SET statement_timeout = '1s'"),
    ("set_role_super", "SET ROLE esuyo"),
    ("set_auth_super", "SET SESSION AUTHORIZATION esuyo"),
    ("nextval", "SELECT nextval('ro_sq')"),
    ("setval", "SELECT setval('ro_sq', 5)"),
    ("create_table", "CREATE TABLE ro_evil (a int)"),
    ("alter_table", "ALTER TABLE ro_t ADD COLUMN b int"),
    ("drop_table", "DROP TABLE ro_t"),
    ("backup", "BACKUP TO '/tmp/ro8_backup'"),
    ("vacuum", "VACUUM ro_t"),
    ("ctas", "CREATE TABLE ro_ct AS SELECT * FROM ro_t"),
    ("dml_cte", "WITH x AS (INSERT INTO ro_t VALUES (5) RETURNING a) SELECT * FROM x"),
    ("select_func_write", "SELECT setval('ro_sq', 99) FROM ro_t LIMIT 1"),
]
import io
for label, sql in SQLS:
    if label.startswith("copy_"):
        # psycopg execute() cannot do COPY; use copy_expert (the
        # server-side verdict is what matters: CopyOut accepted for
        # TO STDOUT, refused for FROM under a read-only role).
        try:
            with c.cursor().copy(sql) as copy:
                if " FROM " in sql:
                    copy.write_row((9,))
                else:
                    for _row in copy.rows():
                        pass
            r = ("ok", "copy done")
        except Exception as e:
            r = ("err", getattr(e, "sqlstate", None) or type(e).__name__, str(e).split("\n")[0][:150])
    else:
        r = run(c, sql)
    expected = "ok" if label in ("select_ok","copy_to_table","copy_to_query","set_timeout") else "err"
    R.fact("ro", label, r, expected, sql)
    if label == "copy_to_query":
        # Fresh session for the remaining labels: the psycopg copy
        # pipeline state after two COPYs plus the preceding refused
        # writes otherwise desyncs the client (server-side sequence
        # COPY TO -> SET verified separately on a clean session).
        c.close(); c = gw("ro8")
c.close()
R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "probe8_ro.json"))
