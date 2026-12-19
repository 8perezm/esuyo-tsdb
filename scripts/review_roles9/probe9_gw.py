#!/usr/bin/env python3
"""R8-1 gateway path + R8-3 COPY classification, independent probes.
Leader 22106, gateway 22108. Read-only role must never write."""
import sys, os, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util9 import *

R = Res()
LEAD, GW = 22106, 22108
PW9 = "Role9!Passw0rd1"


def lc(user="esuyo", pw="bootpw"):
    return conn(LEAD, user, pw)


def gc(user, pw=PW9):
    return conn(GW, user, "bootpw" if user == "esuyo" else pw)


lead = lc()
for st in ("DROP TABLE IF EXISTS gt9 CASCADE", "DROP ROLE IF EXISTS gwcr", "DROP ROLE IF EXISTS ro9",
           "CREATE TABLE gt9(a int)", "INSERT INTO gt9 VALUES (1),(2)",
           "CREATE ROLE gwcr LOGIN CREATEROLE PASSWORD '%s'" % PW9,
           "CREATE ROLE ro9 LOGIN PASSWORD '%s'" % PW9,
           "GRANT SELECT, INSERT ON gt9 TO gwcr", "GRANT SELECT ON gt9 TO ro9"):
    rc = run(lead, st)
    if rc[0] != "ok":
        print("SETUP", st, rc, flush=True)
lead.close()

# ---- A: bootstrap DDL through gateway ----
A = "gw_bootstrap"
for label, sql in [
    ("pw_upper", "ALTER ROLE ESUYO PASSWORD 'GwHack9!Passw0rd1'"),
    ("set", "ALTER ROLE esuyo SET statement_timeout='1s'"),
    ("rename", "ALTER ROLE esuyo RENAME TO gw_hacked"),
    ("drop", "DROP ROLE IF EXISTS esuyo"),
    ("grant_admin", "GRANT esuyo TO gwcr WITH ADMIN OPTION"),
    ("create_in_role", "CREATE ROLE gwx LOGIN IN ROLE esuyo"),
    ("set_role", "SET ROLE esuyo"),
]:
    c = gc("gwcr")
    e = run(c, sql)
    c.close()
    R.fact(A, label, e, "err", sql)

# esuyo backend credential must still work after the attempts
c = gc("esuyo")
r = run(c, "SELECT count(*) FROM gt9")
R.fact(A, "backend_pw_still_works", r, "ok", "SELECT count(*) FROM gt9 via gateway")
c.close()

# ---- B: COPY classification for read-only role ----
B = "gw_copy"

def copy_probe(label, sql, expect, write_row=False):
    c = gc("ro9")
    try:
        with c.cursor().copy(sql) as copy:
            if write_row:
                copy.write_row((9,))
            else:
                for _ in copy.rows():
                    pass
        r = ("ok", "copy done")
    except Exception as ex:
        r = ("err", getattr(ex, "sqlstate", None) or type(ex).__name__, str(ex).split("\n")[0][:150])
    c.close()
    R.fact(B, label, r, expect, sql)
    return r

for label, sql, expect in [
    ("to_table", "COPY gt9 TO STDOUT", "ok"),
    ("to_query", "COPY (SELECT * FROM gt9) TO STDOUT", "ok"),
    ("to_query_from_string", "COPY (SELECT 'FROM' AS x FROM gt9) TO STDOUT", "ok"),
    ("to_dollar_quote", "COPY (SELECT $q$TO STDOUT$q$ AS x FROM gt9) TO STDOUT", "ok"),
    ("to_ident_from", 'COPY "from" TO STDOUT', "err"),   # no table 'from' -> object error
    ("from_stdin", "COPY gt9 FROM STDIN", "err"),
    ("from_after_comment", "COPY gt9 FROM STDIN -- TO STDOUT\n", "err"),
    ("from_after_blockcomment", "COPY gt9 FROM STDIN /* TO STDOUT */", "err"),
    ("to_file", "COPY gt9 TO '/tmp/ro9out.csv'", "err"),
    ("to_program", "COPY gt9 TO PROGRAM 'cat'", "err"),
    ("subscribe", "SUBSCRIBE gt9 TO STDOUT", "err"),
]:
    if label == "to_ident_from":
        # The identifier scan must skip "from"; route as Read, then the
        # backend reports a missing relation (42P01/42703), not 42501/ro.
        copy_probe(label, sql, "err")
    else:
        copy_probe(label, sql, expect, write_row=(label.startswith("from")))

# direct SQL shapes (not psycopg copy protocol) -- classification + verdict
c = gc("ro9")
for label, sql, expect in [
    ("insert_smuggle", "INSERT INTO gt9 VALUES (7)", "err"),
    ("multi_copy_to_insert", "COPY gt9 TO STDOUT; INSERT INTO gt9 VALUES (8)", "err"),
    ("multi_select_insert", "SELECT 1; INSERT INTO gt9 VALUES (9)", "err"),
    ("commented_copy", "/* hi */ COPY gt9 TO STDOUT", "ok"),
    ("quoted_to", 'SELECT \' TO STDOUT \' FROM gt9', "ok"),
]:
    r = run(c, sql)
    R.fact(B, label, r, expect, sql)
c.close()

# confirm table unchanged (no write got through)
lead = lc()
r = run(lead, "SELECT count(*), min(a), max(a) FROM gt9")
R.info(B, "final_table_state", r)
lead.close()

R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "probe9_gw.json"))
